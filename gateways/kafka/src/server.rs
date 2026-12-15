//! The TCP listener for Kafka clients.
//!
//! One future serves every connection of a listener, so a gateway worker
//! owns its connections without a lock. A connection answers one request
//! at a time, in order: it reads the next one after the answer is sent, so
//! a producer that outruns the brokers is held back by TCP.

use crate::api::{self, Api, Header, Refused, error};
use crate::cluster::Cluster;
use crate::metadata;
use crate::produce;
use crate::wire::Reader;
use futures::{StreamExt, stream::FuturesUnordered};
use std::{convert::Infallible, io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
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
    /// Request bytes all connections hold at once. A request that does
    /// not fit waits unread, so TCP holds its client back.
    pub buffered_bytes: usize,
    /// Topics one Metadata request may name.
    pub request_topics: usize,
    /// Partitions one Produce request may name.
    pub request_partitions: usize,
    /// How long a connection may go without completing a request.
    pub idle: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 1024,
            request_bytes: 4 * 1024 * 1024,
            buffered_bytes: 64 * 1024 * 1024,
            request_topics: 1024,
            request_partitions: 1024,
            idle: Duration::from_secs(600),
        }
    }
}

/// The smallest request: API key, version, correlation ID, and a null
/// client ID.
const LEAST_REQUEST: usize = 10;

/// Buffer bytes a connection keeps between requests.
const RETAINED: usize = 64 * 1024;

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
/// cannot answer.
async fn connection(
    mut stream: TcpStream,
    cluster: &Cluster,
    limits: Limits,
    buffered: &Semaphore,
) {
    // Answers are whole messages; nothing gains from delaying them.
    let _ = stream.set_nodelay(true);
    let (mut request, mut answer) = (Vec::new(), Vec::new());
    loop {
        let received = receive(&mut stream, &mut request, limits, buffered);
        let Ok(Ok(_held)) = tokio::time::timeout(limits.idle, received).await else {
            return;
        };
        if respond(&request, &mut answer, cluster, limits)
            .await
            .is_err()
        {
            return;
        }
        // A producer that wants no answer gets none.
        if !answer.is_empty() && stream.write_all(&answer).await.is_err() {
            return;
        }
        // One large request or answer does not size the connection for good.
        request.clear();
        request.shrink_to(RETAINED);
        answer.clear();
        answer.shrink_to(RETAINED);
    }
}

/// Read one request into `request`. Its size is checked first, its share
/// of the listener's bytes is taken next, and the buffer grows only as
/// the bytes arrive. The share is held until the returned permit drops.
async fn receive<'a>(
    stream: &mut TcpStream,
    request: &mut Vec<u8>,
    limits: Limits,
    buffered: &'a Semaphore,
) -> io::Result<tokio::sync::SemaphorePermit<'a>> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    let size = usize::try_from(stream.read_i32().await?).map_err(|_| invalid())?;
    if !(LEAST_REQUEST..=limits.request_bytes).contains(&size) {
        return Err(invalid());
    }
    let share = u32::try_from(size).map_err(|_| invalid())?;
    let held = buffered.acquire_many(share).await;
    let held = held.map_err(|_| invalid())?;
    let read = stream.take(size as u64).read_to_end(request).await?;
    if read != size {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(held)
}

/// Write the framed answer to `request` into `answer`.
async fn respond(
    request: &[u8],
    answer: &mut Vec<u8>,
    cluster: &Cluster,
    limits: Limits,
) -> Result<(), Refused> {
    let mut reader = Reader::new(request);
    let header = match Header::read(&mut reader) {
        Ok(header) => header,
        Err(Refused::Versions { correlation }) => {
            let mut writer = api::begin(answer, correlation, false);
            api::write_versions(&mut writer, 0, error::UNSUPPORTED_VERSION);
            api::seal(answer);
            return Ok(());
        }
        Err(refused) => return Err(refused),
    };
    match header.api {
        Api::ApiVersions => {
            api::read_versions(&mut reader, header.version)?;
            let mut writer = api::begin(answer, header.correlation, header.tagged_answer());
            api::write_versions(&mut writer, header.version, error::NONE);
        }
        Api::Metadata => {
            let asked =
                metadata::Request::read(&mut reader, header.version, limits.request_topics)?;
            let found = cluster.metadata(&asked).await;
            let mut writer = api::begin(answer, header.correlation, header.tagged_answer());
            found.write(&mut writer, header.version);
        }
        Api::Produce => {
            let asked =
                produce::Request::read(&mut reader, header.version, limits.request_partitions)?;
            let Some(appended) = cluster.produce(&asked).await else {
                return Ok(());
            };
            let mut writer = api::begin(answer, header.correlation, header.tagged_answer());
            produce::write(&mut writer, header.version, &appended);
        }
        Api::InitProducerId => {
            let transactional = produce::read_init(&mut reader, header.version)?;
            let mut writer = api::begin(answer, header.correlation, header.tagged_answer());
            let (code, id) = if transactional {
                (error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, -1)
            } else {
                (error::NONE, Cluster::producer_id())
            };
            produce::write_init(&mut writer, header.version, code, id);
        }
    }
    api::seal(answer);
    Ok(())
}

#[cfg(test)]
mod tests;
