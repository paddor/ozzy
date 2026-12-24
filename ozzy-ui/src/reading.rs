//! Reads records as an SDK client of the brokers, for the console and for
//! `ozzy-admin`. The admin endpoints carry none.

use crate::{
    App,
    records::{Page, Record, Span, Start},
};
use ozzy::{
    BrokerLinks, Context, NodeId, Offset, ReaderStart, SecretKey, TopicCheckpoint, TopicReader,
    TopicReaderConfig, TopicReaderError, WriterRuntime,
    client::{Batching, Compression, Config, Target},
    deployment::broker_address,
};
use ozzy_config::Deployment;
use std::{future::Future, pin::Pin, rc::Rc, time::Duration};
use tokio::time::{Instant, timeout_at};

/// How long reading a page may take.
const TIMEOUT: Duration = Duration::from_secs(5);
/// Bytes of records after which a page ends.
const PAGE_BYTES: u64 = 4 * 1024 * 1024;
/// Largest frame and record, then records and parts, sent and received at once.
const BOUNDS: [usize; 6] = [1024 * 1024, 1024 * 1024, 1024, 4096, 1024, 4096];
/// Deliveries that wait for the reader.
const QUEUE: usize = 4;
/// Most partitions a topic can have.
const PARTITIONS: usize = 65_536;

/// Where the brokers serve clients, and the key to prove to them.
#[derive(Clone, Debug)]
pub struct Reader {
    deployment: Deployment,
    key: Option<SecretKey>,
    context: Option<Context>,
}

impl Reader {
    /// A reader of the brokers of `deployment`. It may read what the holder of
    /// `key` may.
    pub const fn new(deployment: Deployment, key: Option<SecretKey>) -> Self {
        Self {
            deployment,
            key,
            context: None,
        }
    }

    /// Read through `context`, as brokers on inproc need. Otherwise each read
    /// has a context of its own.
    #[must_use]
    pub fn through(mut self, context: Context) -> Self {
        self.context = Some(context);
        self
    }

    /// Read `span`. `nodes` names every broker's ID.
    ///
    /// # Errors
    ///
    /// Says what the brokers refused, or that they did not answer in time.
    pub async fn read(&self, nodes: &[(String, NodeId)], span: &Span) -> Result<Page, String> {
        let deadline = Instant::now() + TIMEOUT;
        let context = self.context.clone();
        let runtime = context.map_or_else(WriterRuntime::new, WriterRuntime::with_context);
        let runtime = runtime.map_err(|error| error.to_string())?;
        let config = self.config(nodes)?;
        let links = timeout_at(deadline, BrokerLinks::connect(&runtime, config.links));
        let links = links.await.map_err(|_| late())?;
        let links = links.map_err(|error| error.to_string())?;
        let page = page(&links, span, deadline).await;
        let _ = links.shutdown().await;
        page
    }

    fn config(&self, nodes: &[(String, NodeId)]) -> Result<Config, String> {
        let brokers = nodes.iter().map(|(name, node)| {
            let address = broker_address(&self.deployment, name, *node, None);
            address.map_err(|error| error.to_string())
        });
        let target = Target {
            brokers: brokers.collect::<Result<_, _>>()?,
            key: self.key.clone(),
        };
        let batching = Batching {
            compression: Compression::Raw,
            target_bytes: None,
            inflight_appends: None,
            pending_bytes: None,
        };
        let mut config = Config::new(target, BOUNDS, [1, 1, 1, QUEUE], TIMEOUT, batching)?;
        // It reads one partition, of a topic that may have many.
        config.links.maximum_partitions = PARTITIONS;
        Ok(config)
    }
}

fn late() -> String {
    format!("no records in {} s", TIMEOUT.as_secs())
}

/// The records of `span` that are there now.
async fn page(links: &BrokerLinks, span: &Span, deadline: Instant) -> Result<Page, String> {
    let read = async |start| timeout_at(deadline, open(links, span, start)).await;
    let start = match span.from {
        Start::Offset(offset) => at(links, span, offset, deadline).await?,
        Start::Since(time) => ReaderStart::Timestamp(time),
        Start::Newest => {
            let (reader, page) = opened(read(ReaderStart::Latest).await)?;
            close(reader).await;
            let first = page.end.saturating_sub(span.count as u64);
            at(links, span, first, deadline).await?
        }
    };
    let opened_page = match read(start).await {
        Ok(Err(TopicReaderError::RetentionGap { .. })) => read(ReaderStart::Earliest).await,
        read => read,
    };
    let (mut reader, mut page) = opened(opened_page)?;
    let taken = timeout_at(deadline, take(&mut reader, span.count, &mut page)).await;
    close(reader).await;
    match taken {
        Ok(taken) => taken.map_err(|error| error.to_string())?,
        // What came in time is worth showing.
        Err(_) if page.records.is_empty() => return Err(late()),
        Err(_) => {}
    }
    Ok(page)
}

/// A start at `offset`.
async fn at(
    links: &BrokerLinks,
    span: &Span,
    offset: u64,
    deadline: Instant,
) -> Result<ReaderStart, String> {
    if offset == 0 {
        return Ok(ReaderStart::Earliest);
    }
    let topic = timeout_at(deadline, links.topic(&span.topic)).await;
    let topic = topic.map_err(|_| late())?;
    let topic = topic.map_err(|error| error.to_string())?;
    Ok(ReaderStart::Checkpoint(TopicCheckpoint {
        topic: topic.id(),
        positions: vec![(span.partition, Offset::new(offset))],
    }))
}

type Opened = Result<(TopicReader, Page), TopicReaderError>;

fn opened(
    opened: Result<Opened, tokio::time::error::Elapsed>,
) -> Result<(TopicReader, Page), String> {
    opened
        .map_err(|_| late())?
        .map_err(|error| error.to_string())
}

/// A reader of the partition from `start` on, and a page that knows where
/// that is but has no records yet.
async fn open(links: &BrokerLinks, span: &Span, start: ReaderStart) -> Opened {
    let config = TopicReaderConfig {
        start,
        partitions: Some(vec![span.partition]),
        ..TopicReaderConfig::default()
    };
    let mut reader = TopicReader::open(links.clone(), &span.topic, config).await?;
    let subscribed = reader.subscribed().await;
    let position = reader.position(span.partition);
    match (subscribed, position) {
        (Ok(()), Some(position)) => {
            let page = Page {
                start: position.start.get(),
                end: position.end.get(),
                records: Vec::new(),
            };
            Ok((reader, page))
        }
        (subscribed, _) => {
            close(reader).await;
            Err(subscribed.err().unwrap_or(TopicReaderError::Closed))
        }
    }
}

async fn close(mut reader: TopicReader) {
    let _ = reader.close().await;
}

/// Add up to `count` records to `page`, none past its end.
async fn take(
    reader: &mut TopicReader,
    count: usize,
    page: &mut Page,
) -> Result<(), TopicReaderError> {
    let (mut next, mut bytes) = (page.start, 0);
    while next < page.end && page.records.len() < count && bytes < PAGE_BYTES {
        let read = reader.next().await?;
        let record = Record {
            offset: read.offset.get(),
            id: read.message_id,
            payload: read.payload,
        };
        next = record.offset + 1;
        bytes += record.bytes();
        page.records.push(record);
    }
    Ok(())
}

/// A page on its way.
type Read = Pin<Box<dyn Future<Output = Result<Page, String>>>>;

/// The reads of a console, one at a time.
pub struct Reading {
    reader: Option<Rc<Reader>>,
    running: Option<Read>,
}

impl std::fmt::Debug for Reading {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reading")
            .field("reader", &self.reader)
            .field("running", &self.running.is_some())
            .finish()
    }
}

impl Reading {
    /// Read through `reader`. Without one, every read fails.
    pub fn new(reader: Option<Reader>) -> Self {
        Self {
            reader: reader.map(Rc::new),
            running: None,
        }
    }

    /// Read `span` of the brokers `app` shows, in place of what is read now.
    pub fn read(&mut self, app: &App, span: Span) {
        let (reader, nodes) = (self.reader.clone(), app.brokers().to_vec());
        self.running = Some(Box::pin(async move {
            let reader = reader.ok_or_else(|| NO_CONFIG.to_owned())?;
            reader.read(&nodes, &span).await
        }));
    }

    /// The page that is read, for [`App::read`]. Pending while none is.
    /// Cancel safe: a dropped call loses no page.
    pub async fn next(&mut self) -> Result<Page, String> {
        let Some(running) = &mut self.running else {
            return std::future::pending().await;
        };
        let read = running.await;
        self.running = None;
        read
    }
}

/// Why there is no [`Reader`].
pub const NO_CONFIG: &str = "reading records takes --config, which names the brokers' endpoints";
