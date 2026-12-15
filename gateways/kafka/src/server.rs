//! The TCP listener for Kafka clients.
//!
//! One future serves every connection of a listener, so a gateway worker
//! owns its connections without a lock. A connection works on several
//! requests at once and answers them in order. It reads the next request
//! once the records of the one before are admitted, so they keep their
//! order, and once a Fetch before it is answered, as a Kafka broker
//! holds back a connection's requests until it answers one. With
//! [`Limits::pipelined`] requests unanswered it reads no more, so a
//! producer that outruns the brokers is held back by TCP.

use crate::api::{self, Api, Header, Refused, error};
use crate::cluster::Cluster;
use crate::cursors::{Bounds, Cursors};
use crate::fetch;
use crate::metadata;
use crate::produce;
use crate::wire::Reader;
use futures::{
    StreamExt,
    stream::{FuturesOrdered, FuturesUnordered},
};
use std::{cell::Cell, convert::Infallible, io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, SemaphorePermit, oneshot},
    time::Instant,
};

/// Bounds of one listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Connections served at once. Further clients wait in the listen
    /// queue.
    pub connections: usize,
    /// Largest request, without its size prefix. A larger one closes the
    /// connection before anything is allocated for it.
    pub request_bytes: usize,
    /// Request and answer bytes all connections hold at once. A request
    /// that does not fit waits unread, so TCP holds its client back.
    pub buffered_bytes: usize,
    /// Requests one connection works on at once.
    pub pipelined: usize,
    /// Topics one Metadata request may name.
    pub request_topics: usize,
    /// Partitions one Produce, Fetch, or `ListOffsets` request may name.
    pub request_partitions: usize,
    /// Bounds of each connection's Fetch requests. Their answers' bytes
    /// count against [`Self::buffered_bytes`] until they are written.
    pub fetch: Bounds,
    /// How long a connection may go without completing a request.
    pub idle: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 1024,
            request_bytes: 4 * 1024 * 1024,
            buffered_bytes: 64 * 1024 * 1024,
            pipelined: 8,
            request_topics: 1024,
            request_partitions: 1024,
            fetch: Bounds {
                readers: 1024,
                idle: Duration::from_secs(60),
                wait: Duration::from_secs(30),
                bytes: 8 * 1024 * 1024,
            },
            idle: Duration::from_secs(600),
        }
    }
}

/// The smallest request: API key, version, correlation ID, and a null
/// client ID.
const LEAST_REQUEST: usize = 10;

/// Buffer bytes a request starts with. It grows as its bytes arrive.
const FIRST_READ: usize = 64 * 1024;

/// Serve Kafka clients on `listener` until the future is dropped. Dropping
/// it closes every connection.
///
/// # Errors
///
/// Fails when the listener can accept no more connections for a reason
/// that waiting does not cure.
pub async fn serve(
    listener: TcpListener,
    cluster: &Cluster,
    limits: Limits,
) -> io::Result<Infallible> {
    let buffered = Semaphore::new(limits.buffered_bytes.max(limits.request_bytes));
    let buffered = &buffered;
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept(), if connections.len() < limits.connections => {
                match accepted {
                    Ok((stream, _)) => {
                        connections.push(connection(stream, cluster, limits, buffered));
                    }
                    Err(failure) if transient(&failure) => {
                        // Out of descriptors or memory: closing connections
                        // frees them. Do not spin meanwhile.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(failure) => return Err(failure),
                }
            }
            Some(()) = connections.next(), if !connections.is_empty() => {}
        }
    }
}

/// Whether a failed accept says nothing about the listener itself.
fn transient(failure: &io::Error) -> bool {
    !matches!(
        failure.kind(),
        io::ErrorKind::InvalidInput | io::ErrorKind::NotConnected | io::ErrorKind::Unsupported
    )
}

/// Serve one client until it leaves, idles, or sends what the gateway
/// cannot answer. Answers before a request that closes the connection
/// are still sent.
async fn connection(
    mut stream: TcpStream,
    cluster: &Cluster,
    limits: Limits,
    buffered: &Semaphore,
) {
    // Answers are whole messages; nothing gains from delaying them.
    let _ = stream.set_nodelay(true);
    let mut requests = Requests::new(limits, buffered);
    let cursors = Cell::new(Some(Cursors::new(cluster, limits.fetch)));
    let mut answers = FuturesOrdered::new();
    // Until the last request's records are admitted, or the last Fetch is
    // answered, none is read.
    let mut admitting: Option<oneshot::Receiver<()>> = None;
    let idle = tokio::time::sleep(limits.idle);
    tokio::pin!(idle);
    loop {
        let reading = admitting.is_none() && answers.len() < limits.pipelined;
        tokio::select! {
            Some(answered) = answers.next() => {
                let Ok((answer, _held)): Result<(Vec<u8>, _), Refused> = answered else {
                    return;
                };
                // A producer that wants no answer gets none.
                if !answer.is_empty() && stream.write_all(&answer).await.is_err() {
                    return;
                }
                idle.as_mut().reset(Instant::now() + limits.idle);
            }
            () = wait(admitting.as_mut()), if admitting.is_some() => {
                admitting = None;
            }
            received = requests.next(&mut stream), if reading => {
                let Ok((request, held)) = received else {
                    return;
                };
                idle.as_mut().reset(Instant::now() + limits.idle);
                let (admitted, signal) = oneshot::channel();
                let serving = Serving { cluster, limits, buffered, cursors: &cursors };
                answers.push_back(respond(request, held, serving, admitted));
                admitting = Some(signal);
            }
            () = &mut idle, if answers.is_empty() => return,
        }
    }
}

/// Wait for a request's records to be admitted, or for its answer to be
/// given up.
async fn wait(admitted: Option<&mut oneshot::Receiver<()>>) {
    if let Some(admitted) = admitted {
        let _ = admitted.await;
    }
}

/// The requests of one connection, read one at a time. What a read has
/// taken stays here, so a read that is dropped half done loses nothing.
struct Requests<'a> {
    limits: Limits,
    buffered: &'a Semaphore,
    /// The size prefix, and how much of it has arrived.
    prefix: ([u8; 4], usize),
    /// The listener's bytes the request holds, once its size is known.
    held: Option<SemaphorePermit<'a>>,
    request: Vec<u8>,
}

impl<'a> Requests<'a> {
    const fn new(limits: Limits, buffered: &'a Semaphore) -> Self {
        Self {
            limits,
            buffered,
            prefix: ([0; 4], 0),
            held: None,
            request: Vec::new(),
        }
    }

    /// The next request, and its share of the listener's bytes. Its size
    /// is checked first, its share is taken next, and its buffer grows
    /// only as its bytes arrive.
    async fn next(&mut self, stream: &mut TcpStream) -> io::Result<(Vec<u8>, SemaphorePermit<'a>)> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let (prefix, arrived) = &mut self.prefix;
        while *arrived < prefix.len() {
            match stream.read(&mut prefix[*arrived..]).await? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                read => *arrived += read,
            }
        }
        let size = usize::try_from(i32::from_be_bytes(*prefix)).map_err(|_| invalid())?;
        if !(LEAST_REQUEST..=self.limits.request_bytes).contains(&size) {
            return Err(invalid());
        }
        if self.held.is_none() {
            let share = u32::try_from(size).map_err(|_| invalid())?;
            let held = self.buffered.acquire_many(share).await;
            self.held = Some(held.map_err(|_| invalid())?);
        }
        self.request.reserve_exact(size.min(FIRST_READ));
        while self.request.len() < size {
            let rest = (size - self.request.len()) as u64;
            if (&mut *stream)
                .take(rest)
                .read_buf(&mut self.request)
                .await?
                == 0
            {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        self.prefix.1 = 0;
        let held = self.held.take().ok_or_else(invalid)?;
        Ok((std::mem::take(&mut self.request), held))
    }
}

/// What a connection's requests are served from.
#[derive(Clone, Copy)]
struct Serving<'c, 'k> {
    cluster: &'c Cluster,
    limits: Limits,
    buffered: &'c Semaphore,
    /// The connection's partition readers, taken by the Fetch that runs.
    cursors: &'k Cell<Option<Cursors<'c>>>,
}

/// The framed answer to `request`, empty if the client wants none, with
/// the listener's bytes it holds until it is written. `admitted` is
/// dropped once the request's records are admitted, a Fetch's once it is
/// answered, any other's right away.
async fn respond<'c>(
    request: Vec<u8>,
    mut held: SemaphorePermit<'c>,
    serving: Serving<'c, '_>,
    admitted: oneshot::Sender<()>,
) -> Result<(Vec<u8>, SemaphorePermit<'c>), Refused> {
    let mut reader = Reader::new(&request);
    let header = match Header::read(&mut reader) {
        Ok(header) => header,
        Err(Refused::Versions { correlation }) => {
            let mut answer = Vec::new();
            let mut writer = api::begin(&mut answer, correlation, false);
            api::write_versions(&mut writer, 0, error::UNSUPPORTED_VERSION, false);
            api::seal(&mut answer);
            return Ok((answer, held));
        }
        Err(refused) => return Err(refused),
    };
    let mut admitted = Some(admitted);
    if !matches!(header.api, Api::Produce | Api::Fetch) {
        admitted = None;
    }
    let answer = serving.answer(&header, &mut reader, &mut held, &mut admitted);
    let Some(mut answer) = answer.await? else {
        return Ok((Vec::new(), held));
    };
    api::seal(&mut answer);
    Ok((answer, held))
}

impl<'c> Serving<'c, '_> {
    /// The answer to the request `header` begins, whose body `reader`
    /// stands at, before its size: `None` if the client wants none.
    async fn answer(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        held: &mut SemaphorePermit<'c>,
        admitted: &mut Option<oneshot::Sender<()>>,
    ) -> Result<Option<Vec<u8>>, Refused> {
        let (cluster, limits, version) = (self.cluster, self.limits, header.version);
        let mut answer = Vec::new();
        let mut writer = api::begin(&mut answer, header.correlation, header.tagged_answer());
        match header.api {
            Api::ApiVersions => {
                api::read_versions(reader, version)?;
                api::write_versions(&mut writer, version, error::NONE, false);
            }
            Api::Metadata => {
                let asked = metadata::Request::read(reader, version, limits.request_topics)?;
                cluster.metadata(&asked).await.write(&mut writer, version);
            }
            Api::Produce => {
                let asked = produce::Request::read(reader, version, limits.request_partitions)?;
                let produced = cluster.produce(&asked).await;
                drop(admitted.take());
                let Some(appended) = produced.answer().await else {
                    return Ok(None);
                };
                produce::write(&mut writer, version, &appended);
            }
            Api::Fetch => {
                let asked = fetch::Request::read(reader, version, limits.request_partitions)?;
                let fetched = self.fetch(&asked, held).await;
                drop(admitted.take());
                fetch::write(&mut writer, version, &fetched);
            }
            Api::ListOffsets => {
                let asked = fetch::read_list(reader, version, limits.request_partitions)?;
                let listed = cluster.list_offsets(&asked).await;
                fetch::write_list(&mut writer, version, &listed);
            }
            // Not served until the gateway has a groups topic.
            Api::FindCoordinator
            | Api::JoinGroup
            | Api::Heartbeat
            | Api::LeaveGroup
            | Api::SyncGroup => return Err(Refused::Close),
            Api::InitProducerId => {
                let transactional = produce::read_init(reader, version)?;
                let (code, id) = if transactional {
                    (error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, -1)
                } else {
                    (error::NONE, Cluster::producer_id())
                };
                produce::write_init(&mut writer, version, code, id);
            }
        }
        Ok(Some(answer))
    }

    /// Answer a Fetch from the connection's cursors. Its records' bytes
    /// join `held`.
    async fn fetch<'a>(
        self,
        asked: &fetch::Request<'a>,
        held: &mut SemaphorePermit<'c>,
    ) -> Vec<(&'a str, Vec<fetch::Fetched>)> {
        let open = self.cursors.take();
        let mut open = open.unwrap_or_else(|| Cursors::new(self.cluster, self.limits.fetch));
        let fetched = open.fetch(asked, self.buffered, held).await;
        self.cursors.set(Some(open));
        fetched
    }
}

#[cfg(test)]
mod tests;
