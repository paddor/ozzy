//! The catalog owner: one thread that reaches the catalog topic as an SDK
//! client does. It appends the requests of its own broker and applies
//! every entry, its own and those of the other brokers, in offset order.
//! At each start it decides the catalog from its first entry to the end it
//! finds before it has this broker's copies match, and takes requests.

use super::PrincipalError;
use super::{
    Ask, Handle, Reply, Request,
    copies::{self, Copies, Done, Keeper, Work},
    intake::Intake,
    links::{self, LIMITS},
    principals::Principals,
    topics::Topics,
};
use crate::logs::{ChangeError, CreateError, HeldTopic, TopicSpec};
use crate::serving::{Clients, LogHandles};
use crate::{CheckedConfig, StartupError, checked::ClientIds, signal::CloseSignal};
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use omq_tokio::Context;
use ozzy_config::{CATALOG_TOPIC, CatalogEntry, RetentionChange, TopicClass, TopicRoom};
use ozzy_proto::{MessageId, Offset, access::internal_topic};
use ozzy_runtime::{
    profiling,
    replicated::{
        BrokerLinks, BrokerLinksConfig, ReaderStart, RecordInput, RetryPolicy, SdkClock,
        SharedTopicPendingRecord, SharedTopicWriter, SharedTopicWriterConfig, TopicCheckpoint,
        TopicReader, TopicReaderConfig, TopicRecord, WriterRuntime,
    },
};
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::sync::oneshot;
use uuid::Uuid;

/// Wait before the owner tries again what was busy or failed.
const RETRY: Duration = Duration::from_millis(50);
/// Wait before the owner tries again to hold the catalog topic itself.
const HOLD: Duration = Duration::from_secs(5);
/// How often the reader of a silent catalog asks for its route again.
const REFRESH: Duration = Duration::from_secs(1);
/// How long a stopping owner waits for its links to close.
const CLOSE: Duration = Duration::from_secs(2);
/// The catalog state of one broker and its way to the catalog topic.
#[derive(Debug)]
pub(crate) struct Owner {
    handle: Handle,
    /// The requests of this broker, queued or waiting for their entry.
    intake: Intake,
    context: Context,
    /// The link of every session, under a fresh client ID each time.
    links: BrokerLinksConfig,
    ids: ClientIds,
    /// The catalog topic of this deployment.
    catalog: HeldTopic,
    handles: Arc<LogHandles>,
    copies: Copies,
    /// Taken by the thread that serves.
    keeper: Option<Keeper>,
    topics: Topics,
    /// This broker's class, for the entries it makes.
    class: TopicClass,
    principals: Principals,
    /// Whether every entry found at the start is decided.
    decided: bool,
    /// The offset of the next entry to apply.
    next: u64,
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
        let (keeper, copies) = Keeper::new(handles.clone(), clock.clone());
        let owner = Self {
            handle: handle.clone(),
            intake: Intake::new(requests, clock.clone()),
            context: context.clone(),
            links: links::config(checked, clock, clients.key())?,
            ids: checked.client_ids()?,
            catalog,
            handles,
            copies,
            keeper: Some(keeper),
            topics: Topics::new(),
            class,
            principals: Principals::new(clients.policy.clone()),
            decided: false,
            next: 0,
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
        let keeper = self.keeper.take().map(Keeper::run);
        let keeping = async {
            if let Some(keeper) = keeper {
                keeper.await;
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            () = stop.closed() => {}
            () = keeping => {}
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
            let holding = copies::hold(&self.handles, &catalog);
            let held = self.intake.during(holding).await;
            let Err(error) = held else { break };
            let message = format!("catalog: this broker cannot hold the topic: {error}");
            profiling::log(profiling::Level::Error, &message);
            self.intake.pause(HOLD).await;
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
                topic: self.catalog.id(),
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
            if !self.decided && self.next >= end {
                self.decided = true;
                self.principals.catch_up();
                let live = self.topics.live().cloned().collect();
                let deleted = self.topics.deleted().collect();
                self.work(Work::Match { live, deleted }).await;
            }
            tokio::select! {
                record = reader.next() => {
                    self.apply(record.map_err(|error| error.to_string())?).await;
                }
                // Requests wait until the entries before them are decided.
                request = self.intake.turn(self.decided) => {
                    if let Some(request) = request {
                        let appended = self.append(&links, &mut writer, request).await?;
                        appends.extend(appended);
                    }
                }
                Some(done) = self.copies.done.recv() => self.answer(done),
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
    /// still decides the entries before it.
    async fn end(&mut self, reader: &mut TopicReader) -> Result<u64, String> {
        if self.decided {
            return Ok(0);
        }
        let subscribed = self.intake.during(reader.subscribed()).await;
        subscribed.map_err(|error| error.to_string())?;
        Ok(reader.position(0).map_or(0, |position| position.end.get()))
    }

    /// The entry that does what was asked, with the reply that waits for it.
    /// `None` once a request was answered that needs none, or that this
    /// broker refuses as it stands.
    fn entry(&self, ask: Ask, reply: Reply) -> Option<(CatalogEntry, Reply)> {
        match (ask, reply) {
            (Ask::Create(spec), Reply::Create(reply)) => {
                accepted(self.creation(&spec), reply, Reply::Create)
            }
            (Ask::SetRetention(id, retention), Reply::Change(reply)) => {
                let topic = Uuid::from_bytes(*id.as_bytes());
                let changed = self.with_retention(topic, retention, self.next);
                let entry = changed.map(|_| CatalogEntry::SetRetention { topic, retention });
                accepted(entry, reply, Reply::Change)
            }
            (Ask::AddPartitions(id, partitions), Reply::Change(reply)) => {
                let topic = Uuid::from_bytes(*id.as_bytes());
                let room = self.room();
                let changed = self.with_partitions(topic, partitions, room);
                let entry = changed.map(|_| CatalogEntry::AddPartitions {
                    topic,
                    partitions,
                    room,
                });
                accepted(entry, reply, Reply::Change)
            }
            (Ask::Delete(id), reply) => {
                let id = Uuid::from_bytes(*id.as_bytes());
                Some((CatalogEntry::Delete(id), reply))
            }
            (Ask::SetPrincipal(principal, replaces), Reply::Principal(reply)) => {
                let checked = self.principals.check(&principal);
                let entry = checked.map(|()| CatalogEntry::SetPrincipal {
                    replaces,
                    principal,
                });
                accepted(entry, reply, Reply::Principal)
            }
            (Ask::RemovePrincipal(name, replaces), Reply::Principal(reply)) => {
                let ready = self.principals.ready();
                let entry = ready.map(|()| CatalogEntry::RemovePrincipal { name, replaces });
                accepted(entry, reply, Reply::Principal)
            }
            (Ask::ResetPrincipals, Reply::Principal(reply)) => {
                let enabled = self.principals.enabled();
                let entry = enabled.map(|()| CatalogEntry::ResetPrincipals {});
                accepted(entry, reply, Reply::Principal)
            }
            (Ask::Principals, Reply::Principals(reply)) => {
                let _ = reply.send(self.principals.rows());
                None
            }
            (_, reply) => {
                reply.fail("the reply is another request's");
                None
            }
        }
    }

    /// The entry that creates the topic `spec` asks for.
    fn creation(&self, spec: &TopicSpec) -> Result<CatalogEntry, CreateError> {
        if internal_topic(&spec.name) {
            return Err(CreateError::Invalid("the brokers keep such names".into()));
        }
        let held = HeldTopic::new(spec, self.class.sizes());
        self.handles.check_topic(&held)?;
        let HeldTopic {
            topic,
            segment_bytes,
            class,
            ..
        } = held;
        Ok(CatalogEntry::Create {
            segment_bytes,
            class,
            single: self.handles.single(),
            room: self.room(),
            topic,
        })
    }

    /// The room this broker's class has for topics, for the entries it makes.
    const fn room(&self) -> TopicRoom {
        TopicRoom {
            max_topics: self.class.max_topics,
            max_partitions: self.class.max_partitions,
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
        let Request {
            ask,
            reply,
            due,
            room,
        } = request;
        let (ask, reply) = match (ask, reply) {
            (Ask::Held(end), Reply::Held(reply)) => {
                self.report(end, reply).await;
                return Ok(None);
            }
            asked => asked,
        };
        let Some((entry, reply)) = self.entry(ask, reply) else {
            return Ok(None);
        };
        let text = match entry.encode() {
            Ok(text) if text.len() <= LIMITS.max_record_bytes => text,
            Err(error) => {
                reply.fail(&error.to_string());
                return Ok(None);
            }
            Ok(_) => {
                let most = LIMITS.max_record_bytes / 1024;
                reply.fail(&format!("it takes more than the {most} KiB of an entry"));
                return Ok(None);
            }
        };
        let id = MessageId::new();
        // Kept first, so a failed session answers it.
        self.intake.wait(id, reply, due, room);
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

    /// Apply the entry in `record`. The request it came from is answered once
    /// it is carried out, if that was one of this broker's.
    async fn apply(&mut self, record: TopicRecord) {
        let text = record.payload.concat();
        let entry = std::str::from_utf8(&text)
            .ok()
            .and_then(|text| CatalogEntry::decode(text).ok());
        let id = record.message_id;
        let offset = record.offset.get();
        match entry {
            Some(CatalogEntry::Create {
                topic,
                segment_bytes,
                class,
                single,
                room,
            }) => {
                let held = HeldTopic {
                    topic,
                    segment_bytes,
                    class,
                    single,
                };
                self.create(id, &held, room).await;
            }
            Some(CatalogEntry::SetRetention { topic, retention }) => {
                let changed = self.with_retention(topic, retention, offset);
                self.change(id, changed).await;
            }
            Some(CatalogEntry::AddPartitions {
                topic,
                partitions,
                room,
            }) => {
                let changed = self.with_partitions(topic, partitions, room);
                self.change(id, changed).await;
            }
            Some(CatalogEntry::Delete(topic)) => match self.topics.delete(topic) {
                Ok(live) => self.carry_out(Work::Remove(id, topic, live)).await,
                Err(refused) => self.answer(Done::Removed(id, Err(refused))),
            },
            Some(CatalogEntry::SetPrincipal {
                replaces,
                principal,
            }) => {
                let set = self.principals.set(offset, principal, replaces);
                self.changed_principals(set, id);
            }
            Some(CatalogEntry::RemovePrincipal { name, replaces }) => {
                let removed = self.principals.remove(&name, replaces);
                self.changed_principals(removed, id);
            }
            Some(CatalogEntry::ResetPrincipals {}) => {
                self.principals.reset();
                self.changed_principals(Ok(()), id);
            }
            None => self.unreadable(offset, id),
        }
        self.next = record.offset.get() + 1;
        self.handle.advance(self.next);
    }

    /// Create the topic `held` as entry `id` says, or refuse it.
    async fn create(&mut self, id: MessageId, held: &HeldTopic, room: TopicRoom) {
        match self.topics.create(held, room, self.valid(held)) {
            Ok(held) => self.carry_out(Work::Hold(id, held)).await,
            Err(refused) => self.answer(Done::Held(id, Err(refused))),
        }
    }

    /// Have this broker hold the topic as entry `id` `changed` it, or refuse
    /// the change.
    async fn change(&mut self, id: MessageId, changed: Result<HeldTopic, ChangeError>) {
        match changed {
            Ok(held) => {
                self.topics.change(held.clone());
                self.carry_out(Work::Hold(id, held)).await;
            }
            Err(refused) => {
                if let Some(Reply::Change(reply)) = self.intake.applied(id) {
                    let _ = reply.send(Err(refused));
                }
            }
        }
    }

    /// Whether every broker takes `held`, new or changed.
    fn valid(&self, held: &HeldTopic) -> Result<(), CreateError> {
        // Trouble of this broker alone is no verdict on the entry, and the
        // entry itself names the room there was.
        match self.handles.check_topic(held) {
            Err(
                CreateError::Failed(_)
                | CreateError::Full
                | CreateError::Busy
                | CreateError::Stopped,
            ) => Ok(()),
            valid => valid,
        }
    }

    /// Topic `id` with the retention targets the entry at `offset` gives it,
    /// if every broker takes them.
    fn with_retention(
        &self,
        id: Uuid,
        retention: RetentionChange,
        offset: u64,
    ) -> Result<HeldTopic, ChangeError> {
        let held = self.topics.with_retention(id, retention, offset)?;
        self.valid(&held)?;
        Ok(held)
    }

    /// Topic `id` with `partitions` partitions, if every broker takes it so
    /// and there was `room`.
    fn with_partitions(
        &self,
        id: Uuid,
        partitions: u32,
        room: TopicRoom,
    ) -> Result<HeldTopic, ChangeError> {
        let held = self.topics.with_partitions(id, partitions, room)?;
        self.valid(&held)?;
        Ok(held)
    }

    /// Have the keeper do what an entry decided. The entries found at the
    /// start are carried out together, once all are decided.
    async fn carry_out(&mut self, work: Work) {
        if self.decided {
            self.work(work).await;
        }
    }

    /// Tell `reply` whether every entry below `end` is carried out, once
    /// those decided so far are.
    async fn report(&mut self, end: u64, reply: oneshot::Sender<bool>) {
        if self.next < end {
            let _ = reply.send(false);
        } else {
            self.work(Work::Report(reply)).await;
        }
    }

    async fn work(&mut self, work: Work) {
        // It is gone only when the broker stops.
        let _ = self.intake.during(self.copies.work.send(work)).await;
    }

    /// Answer the request whose entry was carried out or refused, if it was
    /// one of this broker's.
    fn answer(&mut self, done: Done) {
        match done {
            Done::Held(id, held) => match self.intake.applied(id) {
                Some(Reply::Create(reply)) => drop(reply.send(held)),
                Some(Reply::Change(reply)) => drop(reply.send(held.map_err(Into::into))),
                _ => {}
            },
            Done::Removed(id, removed) => {
                if let Some(Reply::Delete(reply)) = self.intake.applied(id) {
                    let _ = reply.send(removed);
                }
            }
        }
    }

    /// Publish what entry `id` made of the principals, then answer the
    /// request it came from: the rights it reports are in force on this
    /// broker.
    fn changed_principals(&mut self, changed: Result<(), PrincipalError>, id: MessageId) {
        if changed.is_ok() {
            self.principals.publish();
        }
        if let Some(Reply::Principal(reply)) = self.intake.applied(id) {
            let _ = reply.send(changed);
        }
    }

    /// Pass over the entry at `offset`, which this broker cannot read. It
    /// may have taken rights away, so from here on no principal has any.
    fn unreadable(&mut self, offset: u64, id: MessageId) {
        let (level, effect) = if self.principals.damage(offset) {
            (profiling::Level::Error, "no principal has any rights")
        } else {
            (profiling::Level::Warn, "skipped")
        };
        let message = format!("catalog: entry {offset} is unreadable; {effect}");
        profiling::log(level, &message);
        self.principals.publish();
        if let Some(reply) = self.intake.applied(id) {
            reply.fail("the entry is unreadable");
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

/// The entry with the `reply` that waits for it. One that this broker refuses
/// is answered now.
fn accepted<T, E>(
    entry: Result<CatalogEntry, E>,
    reply: oneshot::Sender<Result<T, E>>,
    waits: impl FnOnce(oneshot::Sender<Result<T, E>>) -> Reply,
) -> Option<(CatalogEntry, Reply)> {
    match entry {
        Ok(entry) => Some((entry, waits(reply))),
        Err(error) => {
            let _ = reply.send(Err(error));
            None
        }
    }
}
