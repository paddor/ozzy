//! The catalog owner: one thread that reaches the catalog topic as an SDK
//! client does. It appends the requests of its own broker and applies
//! every entry, its own and those of the other brokers, in offset order.
//! At each start it decides the catalog from its first entry to the end it
//! finds, then makes this broker's copies match before it goes on.

use super::PrincipalError;
use super::{Ask, Handle, Reply, Request, intake::Intake, principals::Principals, topics::Topics};
use crate::logs::{CreateError, DeleteError, TopicSpec};
use crate::serving::{Clients, LogHandles};
use crate::{CheckedConfig, StartupError, failure, provisioning::ClientIds, signal::CloseSignal};
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use omq_tokio::Context;
use ozzy_config::{CATALOG_TOPIC, CatalogEntry, RecordedTopic};
use ozzy_proto::{
    EnvelopeLimits, MessageId, NodeId, Offset, TopicId, access::internal_topic, data::DataLimits,
    handshake,
};
use ozzy_runtime::{
    SecretKey, profiling,
    replicated::{
        AppendLinkLimits, BrokerLinks, BrokerLinksConfig, ReaderLinkLimits, ReaderStart,
        RecordInput, RetryPolicy, SdkClock, SharedTopicPendingRecord, SharedTopicWriter,
        SharedTopicWriterConfig, TopicCheckpoint, TopicReader, TopicReaderConfig, TopicRecord,
        TopicRoutes, WriterRuntime,
    },
};
use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};
use uuid::Uuid;

/// Wait before the owner tries again what was busy or failed.
const RETRY: Duration = Duration::from_millis(50);
/// Wait before the owner tries again to hold the catalog topic itself.
const HOLD: Duration = Duration::from_secs(5);
/// How often the reader of a silent catalog asks for its route again.
const REFRESH: Duration = Duration::from_secs(1);
/// How long a stopping owner waits for its links to close.
const CLOSE: Duration = Duration::from_secs(2);
/// A catalog entry is a small text record; one APPEND carries a few.
const LIMITS: DataLimits = DataLimits {
    envelope: EnvelopeLimits {
        max_metadata_bytes: 16 * 1024,
        max_payload_bytes: 32 * 1024,
    },
    max_records: 4,
    max_parts: 4,
    max_record_bytes: 8 * 1024,
};

/// The catalog state of one broker and its way to the catalog topic.
#[derive(Debug)]
pub(crate) struct Owner {
    handles: Arc<LogHandles>,
    handle: Handle,
    /// The requests of this broker, queued or waiting for their entry.
    intake: Intake,
    context: Context,
    /// The link of every session, under a fresh client ID each time.
    links: BrokerLinksConfig,
    ids: ClientIds,
    /// The catalog topic of this deployment.
    catalog: TopicSpec,
    topics: Topics,
    principals: Principals,
    /// The offset of the next entry to apply.
    next: u64,
    /// Whether this broker's copies match the entries decided so far. Until
    /// then entries are decided, not applied.
    reconciled: bool,
    /// Topics the catalog holds and this broker could not create, each
    /// with the reason. A failed creation stays as it is until a restart
    /// discards it, and the catalog is applied again.
    unheld: BTreeMap<Uuid, String>,
    /// The links of the running session, to close them when the owner
    /// stops.
    session: Option<BrokerLinks>,
}

/// A request's entry on its way into the catalog.
type Append = std::pin::Pin<Box<dyn Future<Output = (MessageId, Result<(), String>)>>>;

impl Owner {
    /// The owner and the broker handle's way to it. `None` when the
    /// deployment has neither runtime topics nor keys. The policy of
    /// `clients` holds what the configuration allows, when it names keys.
    pub(crate) fn new(
        checked: &CheckedConfig,
        handles: Arc<LogHandles>,
        context: &Context,
        clock: SdkClock,
        clients: &Clients,
    ) -> Result<Option<(Self, Handle)>, StartupError> {
        let Some((catalog, class)) = handles.catalog() else {
            return Ok(None);
        };
        let (handle, requests) = Handle::new(clock.clone());
        let owner = Self {
            handles,
            handle: handle.clone(),
            intake: Intake::new(requests, clock.clone()),
            context: context.clone(),
            links: links(checked, clock, clients.key())?,
            ids: checked.client_ids()?,
            catalog,
            topics: Topics::new(class),
            principals: Principals::new(clients.policy.clone()),
            next: 0,
            reconciled: false,
            unheld: BTreeMap::new(),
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
        loop {
            let held = self.intake.during(hold(&self.handles, &catalog)).await;
            let Err(error) = held else { break };
            let message = format!("catalog: this broker cannot hold the topic: {error}");
            profiling::log(profiling::Level::Error, &message);
            self.intake.during(tokio::time::sleep(HOLD)).await;
        }
        loop {
            let Err(fault) = self.session(runtime).await;
            let message = format!("catalog: {fault}; reconnecting");
            profiling::log(profiling::Level::Warn, &message);
            self.intake.fail(&fault);
            if let Some(links) = self.session.take() {
                let closing = tokio::time::timeout(CLOSE, links.shutdown());
                let _ = self.intake.during(closing).await;
            }
            self.intake.during(tokio::time::sleep(RETRY)).await;
        }
    }

    /// Connect to every broker and follow the catalog topic until the
    /// links or the topic fail.
    async fn session(&mut self, runtime: &WriterRuntime) -> Result<Infallible, String> {
        let mut config = self.links.clone();
        config.local = self.ids.fresh();
        let connecting = BrokerLinks::connect(runtime, config);
        let links = self.intake.during(connecting).await;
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
        let opening = TopicReader::open(links.clone(), CATALOG_TOPIC, config);
        let reader = self.intake.during(opening).await;
        let mut reader = reader.map_err(|error| error.to_string())?;
        let end = self.end(&mut reader).await?;
        let mut writer = None;
        let mut appends = FuturesUnordered::<Append>::new();
        loop {
            if !self.reconciled && self.next >= end {
                self.reconcile().await;
            }
            tokio::select! {
                record = reader.next() => {
                    self.apply(record.map_err(|error| error.to_string())?).await;
                }
                // Requests wait until the copies match the catalog.
                request = self.intake.turn(self.reconciled) => {
                    if let Some(request) = request {
                        let appended = self.append(&links, &mut writer, request).await?;
                        appends.extend(appended);
                    }
                }
                Some((id, appended)) = appends.next() => {
                    // A confirmed entry answers when it is applied.
                    if let Err(error) = appended
                        && let Some(reply) = self.intake.applied(id)
                    {
                        reply.fail(&error);
                    }
                }
            }
        }
    }

    /// Where the catalog ended when `reader` subscribed, while this broker
    /// still decides the entries before it. Zero once its copies match.
    async fn end(&mut self, reader: &mut TopicReader) -> Result<u64, String> {
        if self.reconciled {
            return Ok(0);
        }
        let subscribed = self.intake.during(reader.subscribed()).await;
        subscribed.map_err(|error| error.to_string())?;
        Ok(reader.position(0).map_or(0, |position| position.end.get()))
    }

    /// Make this broker's copies match the entries decided so far. Copies
    /// of deleted topics go first: they may hold the name and room a live
    /// topic needs.
    async fn reconcile(&mut self) {
        let held = self.handles.held_topics().into_iter();
        let stale: Vec<Uuid> = held.filter(|id| !self.topics.lives(*id)).collect();
        for id in stale {
            let _ = self.remove(id).await;
        }
        let live = self.topics.live();
        let live: Vec<_> = live
            .map(|(topic, size)| TopicSpec::recorded_as(topic, size))
            .collect();
        for spec in live {
            let _ = self.keep(&spec).await;
        }
        self.reconciled = true;
        self.principals.catch_up();
    }

    /// The entry that does what was asked, with the reply that waits for it.
    /// `None` once a request was answered that needs none, or that this
    /// broker refuses as it stands.
    fn entry(&self, ask: Ask, reply: Reply) -> Option<(CatalogEntry, Reply)> {
        let entry = match (ask, reply) {
            (Ask::Create(spec), Reply::Create(reply)) => {
                let checked = if internal_topic(&spec.name) {
                    Err(CreateError::Invalid("the brokers keep such names"))
                } else {
                    self.handles.check_topic(&spec)
                };
                if let Err(error) = checked {
                    let _ = reply.send(Err(error));
                    return None;
                }
                let entry = CatalogEntry::Create {
                    topic: spec.recorded(0),
                    segment_bytes: spec.segment_bytes,
                };
                (entry, Reply::Create(reply))
            }
            (Ask::Delete(id), reply) => {
                let id = Uuid::from_bytes(*id.as_bytes());
                (CatalogEntry::Delete(id), reply)
            }
            (Ask::SetPrincipal(principal, replaces), Reply::Principal(reply)) => {
                if let Err(error) = self.principals.check(&principal) {
                    let _ = reply.send(Err(error));
                    return None;
                }
                let entry = CatalogEntry::SetPrincipal {
                    replaces,
                    principal,
                };
                (entry, Reply::Principal(reply))
            }
            (Ask::RemovePrincipal(name, replaces), Reply::Principal(reply)) => {
                if let Err(error) = self.principals.ready() {
                    let _ = reply.send(Err(error));
                    return None;
                }
                let entry = CatalogEntry::RemovePrincipal { name, replaces };
                (entry, Reply::Principal(reply))
            }
            (Ask::Principals, Reply::Principals(reply)) => {
                let _ = reply.send(self.principals.rows());
                return None;
            }
            (_, reply) => {
                reply.fail("the reply is another request's");
                return None;
            }
        };
        Some(entry)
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
        let Request { ask, reply, due } = request;
        let Some((entry, reply)) = self.entry(ask, reply) else {
            return Ok(None);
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
        self.intake.wait(id, reply, due);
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
        let reply = self.intake.applied(record.message_id);
        let offset = record.offset.get();
        match entry {
            Some(CatalogEntry::Create {
                topic,
                segment_bytes,
            }) => {
                let created = self.create(&topic, segment_bytes).await;
                if let Some(Reply::Create(reply)) = reply {
                    let _ = reply.send(created);
                }
            }
            Some(CatalogEntry::Delete(id)) => {
                let deleted = self.delete(id).await;
                if let Some(Reply::Delete(reply)) = reply {
                    let _ = reply.send(deleted);
                }
            }
            Some(CatalogEntry::SetPrincipal {
                replaces,
                principal,
            }) => {
                let set = self.principals.set(offset, principal, replaces);
                self.changed_principals(set, reply);
            }
            Some(CatalogEntry::RemovePrincipal { name, replaces }) => {
                let removed = self.principals.remove(&name, replaces);
                self.changed_principals(removed, reply);
            }
            None => self.unreadable(offset, reply),
        }
        self.next = record.offset.get() + 1;
        self.handle.advance(self.next);
    }

    /// Publish what an entry made of the principals, then answer the request
    /// it came from: the rights it reports are in force on this broker.
    fn changed_principals(&self, changed: Result<(), PrincipalError>, reply: Option<Reply>) {
        if changed.is_ok() {
            self.principals.publish();
        }
        if let Some(Reply::Principal(reply)) = reply {
            let _ = reply.send(changed);
        }
    }

    /// Pass over the entry at `offset`, which this broker cannot read. It
    /// may have taken rights away, so from here on no principal has any.
    fn unreadable(&mut self, offset: u64, reply: Option<Reply>) {
        let (level, effect) = if self.principals.damage(offset) {
            (profiling::Level::Error, "no principal has any rights")
        } else {
            (profiling::Level::Warn, "skipped")
        };
        let message = format!("catalog: entry {offset} is unreadable; {effect}");
        profiling::log(level, &message);
        self.principals.publish();
        if let Some(reply) = reply {
            reply.fail("the entry is unreadable");
        }
    }

    /// Decide the creation of `topic` as every broker does, then hold this
    /// broker's copy once its copies match the catalog.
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
        if !self.reconciled {
            return Ok(());
        }
        self.keep(&spec).await
    }

    /// Hold this broker's copy of the live topic `spec`. A copy it cannot
    /// make stays missing until a restart.
    async fn keep(&mut self, spec: &TopicSpec) -> Result<(), CreateError> {
        let id = Uuid::from_bytes(*spec.id.as_bytes());
        if let Some(reason) = self.unheld.get(&id) {
            return Err(CreateError::Failed(reason.clone()));
        }
        let held = hold(&self.handles, spec).await;
        if let Err(error) = &held {
            let name = &spec.name;
            let reason = format!("this broker cannot hold topic {name}: {error}");
            let message = format!("catalog: {reason}; a restart tries again");
            profiling::log(profiling::Level::Error, &message);
            self.unheld.insert(id, reason);
        }
        held
    }

    /// Decide the deletion of topic `id` as every broker does, then remove
    /// this broker's copy once its copies match the catalog.
    async fn delete(&mut self, id: Uuid) -> Result<(), DeleteError> {
        self.topics.delete(id)?;
        if !self.reconciled {
            return Ok(());
        }
        self.remove(id).await
    }

    /// Remove this broker's copy of the deleted topic `id`.
    async fn remove(&mut self, id: Uuid) -> Result<(), DeleteError> {
        let unfinished = self.unheld.remove(&id).is_some();
        let topic = TopicId::from_bytes(*id.as_bytes());
        loop {
            match self.handles.delete_topic(topic).await {
                // What this broker could not create stays busy until a
                // restart discards it; the rest of the copy is gone.
                Err(DeleteError::Busy) if unfinished => return Ok(()),
                Err(DeleteError::Busy) => tokio::time::sleep(RETRY).await,
                // Unknown: nothing of it was created here.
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
fn links(
    checked: &CheckedConfig,
    clock: SdkClock,
    key: Option<&SecretKey>,
) -> Result<BrokerLinksConfig, StartupError> {
    let roles = handshake::PRODUCER | handshake::CONSUMER;
    let mut parameters = handshake::Parameters::streaming(LIMITS, roles).map_err(failure)?;
    parameters.capabilities |= handshake::OWNER_ROUTING | handshake::OWNER_READ;
    let brokers = checked.own_addresses(key)?;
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
        key: key.cloned(),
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
