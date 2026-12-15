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
use crate::configs;
use crate::coordinator::Client;
use crate::cursors::{Bounds, Cursors};
use crate::deleting::{self, OffsetDelete};
use crate::fetch;
use crate::groups::Groups;
use crate::listing::{self, List};
use crate::membership::{self, Find, Found, Heartbeat, Join, Leave, Sync};
use crate::metadata;
use crate::offsets::{self, Commit};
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
    groups: Option<&Groups>,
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
                        let shared = Shared { cluster, groups, limits, buffered };
                        connections.push(connection(stream, shared));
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
async fn connection(mut stream: TcpStream, shared: Shared<'_>) {
    let Shared {
        cluster,
        groups,
        limits,
        buffered,
    } = shared;
    // Answers are whole messages; nothing gains from delaying them.
    let _ = stream.set_nodelay(true);
    // Kafka names a member's host as `/address`.
    let peer = stream
        .peer_addr()
        .map_or_else(|_| String::new(), |peer| format!("/{}", peer.ip()));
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
                let serving = Serving { cluster, groups, limits, buffered, cursors: &cursors, peer: &peer };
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

/// What every connection of a listener shares.
#[derive(Clone, Copy)]
struct Shared<'c> {
    cluster: &'c Cluster,
    groups: Option<&'c Groups>,
    limits: Limits,
    buffered: &'c Semaphore,
}

/// What a connection's requests are served from.
#[derive(Clone, Copy)]
struct Serving<'c, 'k> {
    cluster: &'c Cluster,
    /// The consumer groups, if the gateway has a groups topic.
    groups: Option<&'c Groups>,
    /// The client's address, as Kafka names a member's host.
    peer: &'k str,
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
            let groups = serving.groups.is_some();
            api::write_versions(&mut writer, 0, error::UNSUPPORTED_VERSION, groups);
            api::seal(&mut answer);
            return Ok((answer, held));
        }
        Err(refused) => return Err(refused),
    };
    if header.api.grouped() && serving.groups.is_none() {
        return Err(Refused::Close);
    }
    let mut admitted = Some(admitted);
    // A Produce holds back the next request until its records are
    // admitted; a Fetch or a group request that waits until it is answered.
    if !matches!(
        header.api,
        Api::Produce | Api::Fetch | Api::JoinGroup | Api::SyncGroup | Api::OffsetCommit
    ) {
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
                api::write_versions(&mut writer, version, error::NONE, self.groups.is_some());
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
            Api::FindCoordinator
            | Api::JoinGroup
            | Api::Heartbeat
            | Api::LeaveGroup
            | Api::SyncGroup => {
                let groups = self.groups.ok_or(Refused::Close)?;
                self.group(header, reader, &mut writer, groups).await?;
                drop(admitted.take());
            }
            Api::OffsetCommit
            | Api::OffsetFetch
            | Api::DescribeGroups
            | Api::ListGroups
            | Api::DeleteGroups
            | Api::OffsetDelete => {
                let groups = self.groups.ok_or(Refused::Close)?;
                self.stored(header, reader, &mut writer, groups).await?;
                drop(admitted.take());
            }
            Api::InitProducerId | Api::DescribeConfigs | Api::DescribeCluster => {
                self.plain(header, reader, &mut writer)?;
            }
        }
        Ok(Some(answer))
    }

    /// Answer a request the gateway answers at once, whose body `reader`
    /// stands at.
    fn plain(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        writer: &mut crate::wire::Writer<'_>,
    ) -> Result<(), Refused> {
        let version = header.version;
        match header.api {
            Api::InitProducerId => {
                let (code, id) = Cluster::init_producer(produce::read_init(reader, version)?);
                produce::write_init(writer, version, code, id);
            }
            Api::DescribeConfigs => {
                let asked = configs::read(reader, version, self.limits.request_topics)?;
                configs::write(writer, version, &self.cluster.configs(&asked));
            }
            Api::DescribeCluster => {
                let asked = metadata::Describe::read(reader, version)?;
                self.cluster.nodes().describe(writer, version, asked);
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }

    /// Answer a group request, whose body `reader` stands at.
    async fn group(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        writer: &mut crate::wire::Writer<'_>,
        groups: &Groups,
    ) -> Result<(), Refused> {
        let (limits, version) = (self.limits, header.version);
        match header.api {
            Api::FindCoordinator => {
                let asked = Find::read(reader, version, limits.request_topics)?;
                // As Metadata does, a coordinator without a known leader
                // gets a short wait for one: on error 15 Sarama sleeps 2 s
                // for Kafka's own offsets topic.
                let deadline = Instant::now() + self.cluster.leader_wait();
                let mut found = Vec::with_capacity(asked.keys.len());
                for key in &asked.keys {
                    found.push(self.find(groups, asked.key_type, key, deadline).await);
                }
                membership::write_find(writer, version, &found);
            }
            Api::JoinGroup => {
                let asked = Join::read(reader, version)?;
                let id = header.client.unwrap_or_default();
                let client = Client {
                    id,
                    host: self.peer,
                    version,
                };
                let answer = groups.join(&asked, client).await;
                membership::write_join(writer, version, &answer);
            }
            Api::SyncGroup => {
                let answer = groups.sync(&Sync::read(reader, version)?).await;
                membership::write_sync(writer, version, &answer);
            }
            Api::Heartbeat => {
                let code = groups.heartbeat(&Heartbeat::read(reader, version)?);
                membership::write_heartbeat(writer, version, code);
            }
            Api::LeaveGroup => {
                let asked = Leave::read(reader, version, limits.request_partitions)?;
                membership::write_leave(writer, version, &groups.leave(&asked));
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }

    /// Answer a request about offsets or about groups, whose body `reader`
    /// stands at.
    async fn stored(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        writer: &mut crate::wire::Writer<'_>,
        groups: &Groups,
    ) -> Result<(), Refused> {
        let (limits, version) = (self.limits, header.version);
        match header.api {
            Api::OffsetCommit => {
                let asked = Commit::read(reader, version, limits.request_partitions)?;
                let codes = groups.commit(&asked).await;
                let topics = coded(&asked.topics, |p| p.partition, codes);
                offsets::write_commit(writer, version, &topics);
            }
            Api::OffsetFetch => {
                let asked = offsets::read_fetch(reader, version, limits.request_partitions)?;
                offsets::write_fetch(writer, version, &groups.fetch(&asked));
            }
            Api::DescribeGroups => {
                let asked = listing::read_describe(reader, version, limits.request_topics)?;
                listing::write_describe(writer, version, &groups.describe(&asked));
            }
            Api::ListGroups => {
                let (error, listed) =
                    groups.list(&List::read(reader, version, limits.request_topics)?);
                listing::write_list(writer, version, error, &listed);
            }
            Api::DeleteGroups => {
                let asked = deleting::read_groups(reader, version, limits.request_topics)?;
                deleting::write_groups(writer, version, &groups.delete(&asked).await);
            }
            Api::OffsetDelete => {
                let asked = OffsetDelete::read(reader, limits.request_partitions)?;
                let (error, codes) = groups.delete_offsets(&asked).await;
                let asked = if error == error::NONE {
                    &asked.topics[..]
                } else {
                    &[]
                };
                deleting::write_offsets(writer, error, &coded(asked, |p| *p, codes));
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }

    /// The coordinator of `key`: the gateway beside the leader of its
    /// groups partition. The gateway coordinates no transactions.
    async fn find<'a>(
        self,
        groups: &Groups,
        key_type: i8,
        key: &'a str,
        deadline: Instant,
    ) -> Found<'a>
    where
        'c: 'a,
    {
        let refused = |error| Found {
            key,
            error,
            node: -1,
            host: "",
            port: -1,
        };
        if key_type != membership::GROUP_KEY {
            return refused(error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
        }
        let node = match groups.coordinator_by(key, deadline).await {
            Ok(node) => node,
            Err(code) => return refused(code),
        };
        match self.cluster.gateway(node) {
            Some(gateway) => Found {
                key,
                error: error::NONE,
                node: gateway.id,
                host: &gateway.host,
                port: gateway.port,
            },
            None => refused(error::COORDINATOR_NOT_AVAILABLE),
        }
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

/// Each partition of `topics` with its code from `codes`, in order.
fn coded<'a, T>(
    topics: &[(&'a str, Vec<T>)],
    partition: impl Fn(&T) -> i32,
    codes: Vec<i16>,
) -> Vec<(&'a str, Vec<(i32, i16)>)> {
    let mut codes = codes.into_iter();
    let mut code = || codes.next().unwrap_or(error::UNKNOWN_SERVER_ERROR);
    let topic = |(name, given): &(&'a str, Vec<T>)| {
        (
            *name,
            given.iter().map(|p| (partition(p), code())).collect(),
        )
    };
    topics.iter().map(topic).collect()
}

#[cfg(test)]
mod tests;
