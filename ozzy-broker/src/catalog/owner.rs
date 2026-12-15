//! The catalog owner: one thread that reaches the catalog topic as an SDK
//! client does. It appends the requests of its own broker and applies
//! every entry, its own and those of the other brokers, in offset order.
//! At each start it applies the catalog from its first entry; the broker
//! already holds what earlier runs made of them.

use super::{Handle, Request, topics::Topics};
use crate::logs::{CreateError, DeleteError, TopicSpec};
use crate::serving::LogHandles;
use crate::{CheckedConfig, StartupError, failure, signal::CloseSignal};
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use omq_tokio::Context;
use ozzy_config::{CATALOG_TOPIC, CatalogEntry, RecordedTopic};
use ozzy_proto::{EnvelopeLimits, MessageId, NodeId, Offset, TopicId, data::DataLimits, handshake};
use ozzy_runtime::{
    profiling,
    replicated::{
        AppendLinkLimits, BrokerLinks, BrokerLinksConfig, ReaderLinkLimits, ReaderStart,
        RecordInput, RetryPolicy, SdkClock, SharedTopicPendingRecord, SharedTopicWriter,
        SharedTopicWriterConfig, TopicCheckpoint, TopicReader, TopicReaderConfig, TopicRecord,
        TopicRoutes, WriterRuntime,
    },
};
use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

/// Wait before the owner tries again what was busy or failed.
const RETRY: Duration = Duration::from_millis(50);
/// How often the reader of a silent catalog asks for its route again.
const REFRESH: Duration = Duration::from_secs(1);
/// How long a stopping owner waits for its links to close.
const CLOSE: Duration = Duration::from_secs(2);
/// A catalog entry is a small text record; one APPEND carries a few.
const LIMITS: DataLimits = DataLimits {
    envelope: EnvelopeLimits {
        max_metadata_bytes: 16 * 1024,
        max_payload_bytes: 8 * 1024,
    },
    max_records: 4,
    max_parts: 4,
    max_record_bytes: 2048,
};

/// Where the result of one request of this broker goes.
#[derive(Debug)]
enum Reply {
    Create(oneshot::Sender<Result<(), CreateError>>),
    Delete(oneshot::Sender<Result<(), DeleteError>>),
}

impl Reply {
    /// Answer that the request has no result: its entry may still be
    /// applied later. Asking again is safe.
    fn fail(self, reason: &str) {
        match self {
            Self::Create(reply) => drop(reply.send(Err(CreateError::Failed(reason.into())))),
            Self::Delete(reply) => drop(reply.send(Err(DeleteError::Failed(reason.into())))),
        }
    }
}

/// The catalog state of one broker and its way to the catalog topic.
#[derive(Debug)]
pub(crate) struct Owner {
    handles: Arc<LogHandles>,
    handle: Handle,
    requests: mpsc::Receiver<Request>,
    context: Context,
    /// The link of every session, under a fresh client ID each time.
    links: BrokerLinksConfig,
    /// The catalog topic of this deployment.
    catalog: TopicSpec,
    topics: Topics,
    /// The offset of the next entry to apply.
    next: u64,
    /// Requests of this broker whose entries are appended and not applied.
    waiting: BTreeMap<MessageId, Reply>,
    /// The links of the running session, to close them when the owner
    /// stops.
    session: Option<BrokerLinks>,
}

/// A request's entry on its way into the catalog.
type Append = std::pin::Pin<Box<dyn Future<Output = (MessageId, Result<(), String>)>>>;

impl Owner {
    /// The owner and the broker handle's way to it. `None` when the
    /// deployment has no runtime topics.
    pub(crate) fn new(
        checked: &CheckedConfig,
        handles: Arc<LogHandles>,
        context: &Context,
        clock: SdkClock,
    ) -> Result<Option<(Self, Handle)>, StartupError> {
        let Some((catalog, class)) = handles.catalog() else {
            return Ok(None);
        };
        let (handle, requests) = Handle::new();
        let owner = Self {
            handles,
            handle: handle.clone(),
            requests,
            context: context.clone(),
            links: links(checked, clock)?,
            catalog,
            topics: Topics::new(class),
            next: 0,
            waiting: BTreeMap::new(),
            session: None,
        };
        Ok(Some((owner, handle)))
    }

    /// Serve on a new thread until `stop` closes.
    pub(crate) fn spawn(self, stop: CloseSignal) -> std::io::Result<std::thread::JoinHandle<()>> {
        std::thread::Builder::new()
            .name("ozzy/catalog".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build();
                match runtime {
                    Ok(runtime) => runtime.block_on(self.serve(stop)),
                    Err(error) => profiling::log(profiling::Level::Error, &error.to_string()),
                }
            })
    }

    async fn serve(mut self, stop: CloseSignal) {
        let runtime = match WriterRuntime::with_context(self.context.clone()) {
            Ok(runtime) => runtime,
            Err(error) => {
                let message = format!("catalog: no SDK runtime: {error}");
                return profiling::log(profiling::Level::Error, &message);
            }
        };
        tokio::select! {
            () = stop.closed() => {}
            () = self.run(&runtime) => {}
        }
        if let Some(links) = self.session.take() {
            let _ = tokio::time::timeout(CLOSE, links.shutdown()).await;
        }
    }

    /// Hold this broker's copy of the catalog topic, then follow the topic
    /// for as long as the broker runs. A session that failed is replaced;
    /// the next one goes on at the first entry not applied yet.
    async fn run(&mut self, runtime: &WriterRuntime) {
        let catalog = self.catalog.clone();
        while let Err(error) = hold(&self.handles, &catalog).await {
            let message = format!("catalog: this broker cannot hold the topic: {error}");
            profiling::log(profiling::Level::Error, &message);
            tokio::time::sleep(20 * RETRY).await;
        }
        loop {
            let Err(fault) = self.session(runtime).await;
            let message = format!("catalog: {fault}; reconnecting");
            profiling::log(profiling::Level::Warn, &message);
            for (_, reply) in std::mem::take(&mut self.waiting) {
                reply.fail(&fault);
            }
            if let Some(links) = self.session.take() {
                let _ = tokio::time::timeout(CLOSE, links.shutdown()).await;
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    /// Connect to every broker and follow the catalog topic until the
    /// links or the topic fail.
    async fn session(&mut self, runtime: &WriterRuntime) -> Result<Infallible, String> {
        let mut config = self.links.clone();
        config.local = NodeId::from_bytes(*Uuid::now_v7().as_bytes());
        let links = BrokerLinks::connect(runtime, config).await;
        let links = links.map_err(|error| error.to_string())?;
        self.session = Some(links.clone());
        let start = match self.next {
            0 => ReaderStart::Earliest,
            next => ReaderStart::Checkpoint(TopicCheckpoint {
                topic: self.catalog.id,
                positions: vec![(0, Offset::new(next))],
            }),
        };
        let config = TopicReaderConfig {
            start,
            partitions: None,
            refresh: REFRESH,
        };
        let reader = TopicReader::open(links.clone(), CATALOG_TOPIC, config).await;
        let mut reader = reader.map_err(|error| error.to_string())?;
        let mut writer = None;
        let mut appends = FuturesUnordered::<Append>::new();
        loop {
            tokio::select! {
                record = reader.next() => {
                    self.apply(record.map_err(|error| error.to_string())?).await;
                }
                Some(request) = self.requests.recv() => {
                    let appended = self.append(&links, &mut writer, request).await?;
                    appends.extend(appended);
                }
                Some((id, appended)) = appends.next() => {
                    // A confirmed entry answers when it is applied.
                    if let Err(error) = appended
                        && let Some(reply) = self.waiting.remove(&id)
                    {
                        reply.fail(&error);
                    }
                }
            }
        }
    }

    /// Append the entry of `request` and keep its reply for the entry's
    /// application. A request this broker would refuse as it stands is
    /// answered now and leaves no entry. An `Err` ends the session.
    async fn append(
        &mut self,
        links: &BrokerLinks,
        writer: &mut Option<SharedTopicWriter>,
        request: Request,
    ) -> Result<Option<Append>, String> {
        let (entry, reply) = match request {
            Request::Create { spec, reply } => {
                let checked = if spec.name.starts_with('_') {
                    Err(CreateError::Invalid("the brokers keep such names"))
                } else {
                    self.handles.check_topic(&spec)
                };
                if let Err(error) = checked {
                    let _ = reply.send(Err(error));
                    return Ok(None);
                }
                let entry = CatalogEntry::Create {
                    topic: spec.recorded(0),
                    segment_bytes: spec.segment_bytes,
                };
                (entry, Reply::Create(reply))
            }
            Request::Delete { id, reply } => {
                let id = Uuid::from_bytes(*id.as_bytes());
                (CatalogEntry::Delete(id), Reply::Delete(reply))
            }
        };
        let text = match entry.encode() {
            Ok(text) if text.len() <= LIMITS.max_record_bytes => text,
            _ => {
                reply.fail("the request does not fit a catalog entry");
                return Ok(None);
            }
        };
        let id = MessageId::new();
        // Kept first, so a failed session answers it.
        self.waiting.insert(id, reply);
        if writer.is_none() {
            let config = SharedTopicWriterConfig::new(LIMITS);
            let retry = RetryPolicy::default();
            let opened = SharedTopicWriter::open(links, CATALOG_TOPIC, config, retry).await;
            *writer = Some(opened.map_err(|error| error.to_string())?);
        }
        let Some(writer) = writer else {
            return Err("no catalog writer".into());
        };
        let record = RecordInput::single(id, Bytes::from(text));
        let pending = writer.send(record, None).await;
        let pending = pending.map_err(|error| error.to_string())?;
        Ok(Some(Box::pin(confirmed(id, pending))))
    }

    /// Apply the entry in `record` and answer the request it came from, if
    /// that was one of this broker's.
    async fn apply(&mut self, record: TopicRecord) {
        let text = record.payload.concat();
        let entry = std::str::from_utf8(&text)
            .ok()
            .and_then(|text| CatalogEntry::decode(text).ok());
        let reply = self.waiting.remove(&record.message_id);
        match (entry, reply) {
            (
                Some(CatalogEntry::Create {
                    topic,
                    segment_bytes,
                }),
                reply,
            ) => {
                let created = self.create(&topic, segment_bytes).await;
                match reply {
                    Some(Reply::Create(reply)) => drop(reply.send(created)),
                    Some(other) => other.fail("the entry is another request's"),
                    None => {}
                }
            }
            (Some(CatalogEntry::Delete(id)), reply) => {
                let deleted = self.delete(id).await;
                match reply {
                    Some(Reply::Delete(reply)) => drop(reply.send(deleted)),
                    Some(other) => other.fail("the entry is another request's"),
                    None => {}
                }
            }
            (None, reply) => {
                let offset = record.offset.get();
                let message = format!("catalog: entry {offset} is no topic operation; skipped");
                profiling::log(profiling::Level::Warn, &message);
                if let Some(reply) = reply {
                    reply.fail("the entry is no topic operation");
                }
            }
        }
        self.next = record.offset.get() + 1;
        self.handle.advance(self.next);
    }

    /// Decide the creation of `topic` as every broker does, then hold this
    /// broker's copy.
    async fn create(
        &mut self,
        topic: &RecordedTopic,
        segment_bytes: Option<u64>,
    ) -> Result<(), CreateError> {
        let spec = TopicSpec::recorded_as(topic, segment_bytes);
        // Trouble of this broker alone is no verdict on the entry.
        let valid = match self.handles.check_topic(&spec) {
            Err(CreateError::Failed(_) | CreateError::Busy | CreateError::Stopped) => Ok(()),
            valid => valid,
        };
        self.topics.create(topic, segment_bytes, valid)?;
        let held = hold(&self.handles, &spec).await;
        if let Err(error) = &held {
            let message = format!(
                "catalog: this broker cannot hold topic {}: {error}; a restart tries again",
                topic.name
            );
            profiling::log(profiling::Level::Error, &message);
        }
        held
    }

    /// Decide the deletion of topic `id` as every broker does, then remove
    /// this broker's copy.
    async fn delete(&mut self, id: Uuid) -> Result<(), DeleteError> {
        self.topics.delete(id)?;
        let topic = TopicId::from_bytes(*id.as_bytes());
        loop {
            match self.handles.delete_topic(topic).await {
                Err(DeleteError::Busy) => tokio::time::sleep(RETRY).await,
                // Unknown: its creation failed here, so nothing is left to
                // remove.
                Ok(()) | Err(DeleteError::Unknown) => return Ok(()),
                Err(error) => {
                    let message = format!("catalog: this broker cannot delete topic {id}: {error}");
                    profiling::log(profiling::Level::Error, &message);
                    return Err(error);
                }
            }
        }
    }
}

/// Create this broker's copy of `spec`, waiting while the broker is busy.
async fn hold(handles: &LogHandles, spec: &TopicSpec) -> Result<(), CreateError> {
    loop {
        match handles.create_topic(spec).await {
            Err(CreateError::Busy) => tokio::time::sleep(RETRY).await,
            // An entry applied before a restart deleted it here.
            Err(CreateError::Deleted) => return Ok(()),
            held => return held,
        }
    }
}

/// Whether the catalog confirmed the entry `id`.
async fn confirmed(
    id: MessageId,
    pending: SharedTopicPendingRecord,
) -> (MessageId, Result<(), String>) {
    let confirmed = pending.confirmed().await;
    (id, confirmed.map(drop).map_err(|error| error.to_string()))
}

/// Producer and consumer links to every broker, with room for the one
/// partition of the catalog topic.
fn links(checked: &CheckedConfig, clock: SdkClock) -> Result<BrokerLinksConfig, StartupError> {
    let roles = handshake::PRODUCER | handshake::CONSUMER;
    let mut parameters = handshake::Parameters::streaming(LIMITS, roles).map_err(failure)?;
    parameters.capabilities |= handshake::OWNER_ROUTING | handshake::OWNER_READ;
    let brokers = checked.broker_addresses()?;
    let mut reader = ReaderLinkLimits {
        subscriptions: 1,
        bytes: 0,
        queue_messages: 4,
    };
    reader.bytes = reader
        .reservation_bytes(LIMITS, brokers.len())
        .ok_or_else(|| failure("catalog reader overflow"))?;
    let mut config = BrokerLinksConfig {
        local: NodeId::from_bytes([0; 16]),
        brokers,
        parameters,
        requests: 8,
        control_bytes: 0,
        routing_bytes: TopicRoutes::reservation_bytes(1)
            .ok_or_else(|| failure("catalog routing overflow"))?,
        append: Some(append_limits()?),
        reader: Some(reader),
        maximum_partitions: 1,
        request_timeout: Duration::from_secs(5),
        retry_interval: Duration::from_millis(100),
        clock,
    };
    config.control_bytes = config
        .control_reservation_bytes()
        .ok_or_else(|| failure("catalog control overflow"))?;
    Ok(config)
}

/// Room for the one writer of the one catalog partition.
fn append_limits() -> Result<AppendLinkLimits, StartupError> {
    let writer = SharedTopicWriterConfig::new(LIMITS);
    let reservation = writer.link_reservation(LIMITS.envelope.max_metadata_bytes);
    let requests = writer.inflight_appends;
    let bytes = reservation.and_then(|reservation| {
        let sending = (requests + 1).checked_mul(reservation.request_bytes)?;
        reservation.idle_bytes.checked_add(sending)
    });
    Ok(AppendLinkLimits {
        writers: 1,
        requests,
        records: requests * LIMITS.max_records,
        bytes: bytes.ok_or_else(|| failure("catalog writer overflow"))?,
    })
}
