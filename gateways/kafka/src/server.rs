//! The TCP listener for Kafka clients.
//!
//! One future serves every connection of a listener, so a gateway worker
//! owns its connections without a lock. A connection works on several
//! requests at once and answers them in order. It reads the next request
//! once the records of the one before are admitted, so they keep their
//! order, and once a Fetch before it is answered, as a Kafka broker
//! holds back a connection's requests until it answers one. With
//! [`Limits::pipelined`] requests unanswered it reads no more, so a
//! producer that outruns the brokers is held back by TCP. Answers that
//! are ready together go out in one write. Group requests go to the
//! thread that owns the consumer groups.

use crate::api::{self, Api, Header, Refused, error};
use crate::cluster::Cluster;
use crate::configs;
use crate::cursors::{Bounds, Cursors};
use crate::fetch;
use crate::groups::asking::Asking;
use crate::metadata;
use crate::produce;
use crate::topics;
use crate::wire::Reader;
use answers::{Answered, Answers};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{cell::Cell, convert::Infallible, io, pin::pin, task::Poll, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, SemaphorePermit, mpsc},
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
    /// that does not fit waits in its connection's input buffer, which
    /// holds up to 64 KiB of read-ahead, or unread, so TCP holds its
    /// client back.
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
    /// How long writing one answer may take. A client that stops reading
    /// is closed, which frees the bytes its answers hold.
    pub write: Duration,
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
            write: Duration::from_secs(30),
        }
    }
}

/// Where a worker's connections come from.
#[derive(Debug)]
pub enum Incoming {
    /// Accepted from this listener.
    Listener(TcpListener),
    /// Accepted by another thread, which hands each over: see [`accept`].
    Handed(mpsc::Receiver<std::net::TcpStream>),
}

impl Incoming {
    /// The next connection. Cancel safe.
    async fn next(&mut self) -> io::Result<TcpStream> {
        match self {
            Self::Listener(listener) => accepted(listener).await,
            Self::Handed(handed) => loop {
                // Without an acceptor no more come.
                let Some(stream) = handed.recv().await else {
                    return std::future::pending().await;
                };
                // One that cannot join this worker's runtime is closed.
                if let Ok(stream) = TcpStream::from_std(stream) {
                    return Ok(stream);
                }
            },
        }
    }
}

/// The next connection `listener` accepts.
///
/// # Errors
///
/// Fails when the listener can accept no more connections for a reason
/// that waiting does not cure.
async fn accepted(listener: &TcpListener) -> io::Result<TcpStream> {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => return Ok(stream),
            Err(failure) if transient(&failure) => {
                // Out of descriptors or memory: closing connections frees
                // them. Do not spin meanwhile.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(failure) => return Err(failure),
        }
    }
}

/// Accept connections on `listener` and hand each to a worker, in turn.
/// One whose worker takes no more goes to the next that does; while none
/// does, the listen queue holds them.
///
/// # Errors
///
/// As [`serve`], or when a worker is gone.
pub async fn accept(
    listener: &TcpListener,
    workers: &[mpsc::Sender<std::net::TcpStream>],
) -> io::Result<Infallible> {
    let gone = || io::Error::other("a gateway worker stopped");
    let mut next = 0;
    loop {
        let mut stream = Some(accepted(listener).await?.into_std()?);
        let count = workers.len();
        for turn in 0..count {
            let Some(given) = stream.take() else {
                break;
            };
            match workers[(next + turn) % count].try_send(given) {
                Ok(()) => next = (next + turn + 1) % count,
                Err(mpsc::error::TrySendError::Full(returned)) => stream = Some(returned),
                Err(mpsc::error::TrySendError::Closed(_)) => return Err(gone()),
            }
        }
        if let Some(stream) = stream {
            let room = workers.iter().map(|worker| Box::pin(worker.reserve()));
            let (room, index, _) = futures::future::select_all(room).await;
            room.map_err(|_| gone())?.send(stream);
            next = (index + 1) % count;
        }
    }
}

/// Serve the Kafka clients `incoming` gives until the future is dropped,
/// and send their group requests to `groups`. Dropping it closes every
/// connection.
///
/// # Errors
///
/// As [`accept`].
pub async fn serve(
    mut incoming: Incoming,
    cluster: &Cluster,
    groups: Option<&Asking>,
    limits: Limits,
) -> io::Result<Infallible> {
    let buffered = Semaphore::new(limits.buffered_bytes.max(limits.request_bytes));
    let (buffered, turn) = (&buffered, &Turn::default());
    let mut connections = FuturesUnordered::new();
    let mut delivering = pin!(async {
        match groups {
            Some(groups) => groups.deliver().await,
            None => std::future::pending().await,
        }
    });
    // Each connection is polled once a turn and takes a bounded share of
    // it: see `Turn`.
    tokio::task::unconstrained(async {
        loop {
            // Answers handed over go to their connections in the same turn.
            tokio::select! {
                biased;
                never = &mut delivering => match never {},
                Some(()) = connections.next(), if !connections.is_empty() => {}
                stream = incoming.next(), if connections.len() < limits.connections => {
                    let shared = Shared { cluster, groups, limits, buffered, turn };
                    connections.push(turn.serve(connection(stream?, shared)));
                }
            }
        }
    })
    .await
}

/// Steps a connection takes in one turn of its worker, each a request read
/// or answers written. A client that keeps its connection busy lets the
/// others go after so many.
const STEPS: u32 = 64;

/// The steps left to the connection being polled. A worker's connections
/// are polled in turn, each at most once a turn, and none goes on past its
/// steps. The runtime's budget is not used: all connections would share
/// it, and the one it ran out on would lose its place to every other, so
/// some connections would fall far behind the rest.
#[derive(Debug, Default)]
struct Turn(Cell<u32>);

impl Turn {
    /// Poll `connection` with a new share of steps each time.
    fn serve<F: Future<Output = ()>>(&self, connection: F) -> impl Future<Output = ()> {
        let mut connection = Box::pin(connection);
        std::future::poll_fn(move |cx| {
            self.0.set(STEPS);
            connection.as_mut().poll(cx)
        })
    }

    /// Take a step, first waiting for the next turn if this one's are
    /// taken.
    async fn step(&self) {
        if self.0.get() == 0 {
            tokio::task::yield_now().await;
        }
        self.0.set(self.0.get().saturating_sub(1));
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
async fn connection(mut stream: TcpStream, shared: Shared<'_>) {
    let Shared {
        cluster,
        limits,
        buffered,
        turn,
        ..
    } = shared;
    // Answers are whole messages; nothing gains from delaying them.
    let _ = stream.set_nodelay(true);
    // Kafka names a member's host as `/address`.
    let peer = stream
        .peer_addr()
        .map_or_else(|_| String::new(), |peer| format!("/{}", peer.ip()));
    let mut requests = requests::Requests::new(limits, buffered);
    let cursors = Cell::new(Some(Cursors::new(cluster, limits.fetch)));
    // Until the last request's records are admitted, or the last Fetch is
    // answered, none is read.
    let admitting = Cell::new(false);
    let mut answers = Answers::new();
    let idle = tokio::time::sleep(limits.idle);
    tokio::pin!(idle);
    loop {
        turn.step().await;
        let reading = !admitting.get() && answers.len() < limits.pipelined;
        // The answers go first: only they admit a request.
        tokio::select! {
            biased;
            Some(closing) = answers.next() => {
                // A request that closes the connection ends it after the
                // answers before it.
                let written = tokio::time::timeout(limits.write, answers.write(&mut stream));
                if !matches!(written.await, Ok(Ok(()))) || closing {
                    return;
                }
                idle.as_mut().reset(Instant::now() + limits.idle);
            }
            () = admitted(&admitting), if admitting.get() => {}
            received = requests.next(&mut stream), if reading => {
                let Ok((request, held)) = received else {
                    return;
                };
                idle.as_mut().reset(Instant::now() + limits.idle);
                let serving = Serving { shared, cursors: &cursors, peer: &peer };
                answers.push(respond(request, held, serving, Admission::new(&admitting)));
            }
            () = &mut idle, if answers.is_empty() => return,
        }
    }
}

/// Ready once the last request read is admitted. It needs no waker:
/// only polling the connection's answers admits a request, and the
/// connection polls them just before.
async fn admitted(admitting: &Cell<bool>) {
    std::future::poll_fn(|_| {
        if admitting.get() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
}

/// Holds back a connection's next request until it is dropped.
struct Admission<'k>(&'k Cell<bool>);

impl<'k> Admission<'k> {
    fn new(admitting: &'k Cell<bool>) -> Self {
        admitting.set(true);
        Self(admitting)
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// What every connection of a listener shares.
#[derive(Clone, Copy)]
struct Shared<'c> {
    cluster: &'c Cluster,
    /// The consumer groups' owner, if the gateway has a groups topic.
    groups: Option<&'c Asking>,
    limits: Limits,
    buffered: &'c Semaphore,
    turn: &'c Turn,
}

/// What a connection's requests are served from.
#[derive(Clone, Copy)]
struct Serving<'c, 'k> {
    shared: Shared<'c>,
    /// The client's address, as Kafka names a member's host.
    peer: &'k str,
    /// The connection's partition readers, taken by the Fetch that runs.
    cursors: &'k Cell<Option<Cursors<'c>>>,
}

/// The framed answer to `request`, empty if the client wants none, with
/// the listener's bytes it holds until it is written. `admitted` is
/// dropped once the request's records are admitted, a Fetch's once it is
/// answered, any other's right away.
async fn respond<'c, 'k>(
    request: Vec<u8>,
    mut held: SemaphorePermit<'c>,
    serving: Serving<'c, 'k>,
    admitted: Admission<'k>,
) -> Answered<'c> {
    let mut reader = Reader::new(&request);
    let header = match Header::read(&mut reader) {
        Ok(header) => header,
        Err(Refused::Versions { correlation }) => {
            let mut answer = Vec::new();
            let mut writer = api::begin(&mut answer, correlation, false);
            let groups = serving.shared.groups.is_some();
            api::write_versions(&mut writer, 0, error::UNSUPPORTED_VERSION, groups);
            api::seal(&mut answer);
            return Ok((answer, held));
        }
        Err(refused) => return Err(refused),
    };
    if header.api.grouped() {
        let groups = serving.shared.groups.ok_or(Refused::Close)?;
        // A group request that waits holds back the next one until it is
        // answered.
        let holds = matches!(
            header.api,
            Api::JoinGroup | Api::SyncGroup | Api::OffsetCommit
        );
        let admitted = holds.then_some(admitted);
        let answer = groups.ask(serving.peer, request).await?;
        drop(admitted);
        return Ok((answer, held));
    }
    let mut admitted = Some(admitted);
    // A Produce holds back the next request until its records are
    // admitted; a Fetch until it is answered.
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
    /// Admit the records of `asked`, then wait for the brokers: `None` if
    /// the producer wants no answer. A refused partition closes the
    /// connection of a producer that wants no answer, as Kafka does, so it
    /// asks Metadata again rather than send on to a gateway that refuses.
    async fn produce<'a>(
        self,
        asked: &produce::Request<'a>,
        admitted: &mut Option<Admission<'_>>,
    ) -> Result<Option<Vec<(&'a str, Vec<produce::Appended>)>>, Refused> {
        let produced = self.shared.cluster.produce(asked).await;
        drop(admitted.take());
        if produced.refused_unanswered() {
            return Err(Refused::Close);
        }
        Ok(produced.answer().await)
    }

    /// The answer to the request `header` begins, whose body `reader`
    /// stands at, before its size: `None` if the client wants none.
    async fn answer(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        held: &mut SemaphorePermit<'c>,
        admitted: &mut Option<Admission<'_>>,
    ) -> Result<Option<Vec<u8>>, Refused> {
        let (cluster, limits) = (self.shared.cluster, self.shared.limits);
        let version = header.version;
        let mut answer = Vec::new();
        let mut writer = api::begin(&mut answer, header.correlation, header.tagged_answer());
        match header.api {
            Api::Metadata => {
                let asked = metadata::Request::read(reader, version, limits.request_topics)?;
                cluster.metadata(&asked).await.write(&mut writer, version);
            }
            Api::Produce => {
                let asked = produce::Request::read(reader, version, limits.request_partitions)?;
                let Some(appended) = self.produce(&asked, admitted).await? else {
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
            // The groups owner answers these: see `respond`.
            Api::FindCoordinator
            | Api::JoinGroup
            | Api::Heartbeat
            | Api::LeaveGroup
            | Api::SyncGroup
            | Api::OffsetCommit
            | Api::OffsetFetch
            | Api::DescribeGroups
            | Api::ListGroups
            | Api::DeleteGroups
            | Api::OffsetDelete => return Err(Refused::Close),
            Api::ApiVersions
            | Api::InitProducerId
            | Api::DescribeConfigs
            | Api::DescribeCluster
            | Api::CreateTopics
            | Api::DeleteTopics => self.plain(header, reader, &mut writer).await?,
        }
        Ok(Some(answer))
    }

    /// Answer a request about versions, producers, topics, or the
    /// cluster, whose body `reader` stands at.
    async fn plain(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        writer: &mut crate::wire::Writer<'_>,
    ) -> Result<(), Refused> {
        let (cluster, most, version) = (
            self.shared.cluster,
            self.shared.limits.request_topics,
            header.version,
        );
        match header.api {
            Api::ApiVersions => {
                api::read_versions(reader, version)?;
                let groups = self.shared.groups.is_some();
                api::write_versions(writer, version, error::NONE, groups);
            }
            Api::DescribeConfigs => {
                let asked = configs::read(reader, version, most)?;
                configs::write(writer, version, &cluster.configs(&asked).await);
            }
            Api::CreateTopics => {
                let asked = topics::Create::read(reader, version, most)?;
                topics::write_create(writer, version, &cluster.create_topics(&asked).await);
            }
            Api::DeleteTopics => {
                let asked = topics::Delete::read(reader, version, most)?;
                topics::write_delete(writer, version, &cluster.delete_topics(&asked).await);
            }
            Api::InitProducerId => {
                let (code, id) = Cluster::init_producer(produce::read_init(reader, version)?);
                produce::write_init(writer, version, code, id);
            }
            Api::DescribeCluster => {
                let asked = metadata::Describe::read(reader, version)?;
                cluster.brokers().nodes().describe(writer, version, asked);
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }

    /// Answer a Fetch from the connection's cursors. Its records' bytes
    /// join `held`.
    async fn fetch<'a>(
        self,
        asked: &fetch::Request<'a>,
        held: &mut SemaphorePermit<'c>,
    ) -> Vec<(&'a str, Vec<fetch::Fetched>)> {
        let open = self.cursors.take();
        let mut open =
            open.unwrap_or_else(|| Cursors::new(self.shared.cluster, self.shared.limits.fetch));
        let fetched = open.fetch(asked, self.shared.buffered, held).await;
        self.cursors.set(Some(open));
        fetched
    }
}

mod answers;
mod requests;
#[cfg(test)]
mod tests;
