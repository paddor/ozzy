//! Bounded subscriptions on established shared broker links. No sockets or tasks.

mod buffers;
mod grants;
mod outgoing;
mod output;
mod publication;
mod receive;

use super::{ActorError, NativeReceive, PartitionActor, reader_cursor::Cursor};
use crate::transport::Frames;
use crate::{
    frontend::{Kind, Link, Links, ShardGrants},
    reader_service::{Delivery, Failure},
    replica_journal::{PartitionReadBuffer, PartitionReadLimits, ReplicaJournal},
};
pub(super) use buffers::Buffers;
use bytes::Bytes;
use futures::task::AtomicWaker;
use omq_tokio::{Message, TrySendError};
use outgoing::Outgoing;
use ozzy_proto::{
    Envelope, LinkSessionId, NodeId, Opcode, PartitionIncarnation, SubscriptionId,
    data::DataLimits, decode_packet, nack::AuthorityHint, reader,
};
use ozzy_replication::driver::ValidationTicket;
use ozzy_replication::{JournalGeneration, PipelineLimits, Prefix, Scope};
use std::{
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// Fixed partition-local reader bounds. Physical broker links remain shared.
#[derive(Clone, Copy, Debug)]
pub struct SharedReaderConfig {
    /// Checked partition incarnation on this actor.
    pub partition: PartitionIncarnation,
    /// Maximum one delivery, narrowed by the link's codec limits.
    pub limits: DataLimits,
    /// Aggregate subscriptions on this partition, including idle readers.
    pub subscriptions: usize,
}

/// What one poll reads with: this broker's identity and the journal view
/// current for the poll.
struct Visit<'a> {
    local: NodeId,
    ticket: Option<ValidationTicket>,
    journal: &'a mut ReplicaJournal,
    now: Duration,
}

/// A consumer and its current link, which bounds and carries replies to it.
#[derive(Clone, Copy, Debug)]
struct Client {
    peer: NodeId,
    link: Link,
}

#[derive(Debug)]
struct Slot {
    peer: NodeId,
    outgoing: Outgoing,
    delivery: Delivery<Cursor>,
    pending: Option<Message>,
    /// The resolved start and the confirmed end when it resolved.
    resolved: Option<(u64, u64)>,
    reply_due: bool,
}

impl Slot {
    /// Whether a visit may have something to do beside sending `pending`. Each
    /// reader has one message on its way, and all readers of a partition share
    /// one arena, which is `free` or not. Every return of either wakes the
    /// partition, so the many readers that wait must cost next to nothing.
    fn wants_visit(&mut self, now: Duration, free: impl FnOnce() -> bool) -> bool {
        self.reply_due
            || (self.delivery.schedule.is_runnable()
                && self.outgoing.ready(now)
                && (self.delivery.cursor.is_reading() || free()))
    }

    /// The cursor for a SUBSCRIBE that replaces this slot's. A client that gives
    /// up waiting sends its start again in a new subscription. A search for a
    /// message ID, or a read behind those of many other readers, can take longer
    /// than that. The client then gets its result, not another one from the
    /// beginning.
    fn next_cursor(&mut self, source: reader::Source, start: reader::Start) -> Option<Cursor> {
        let old = &mut self.delivery;
        if old.source != source {
            return None;
        }
        match start {
            reader::Start::RecordId { .. } if old.subscribe.start == start => {
                Some(old.cursor.repeat(self.resolved.map(|(offset, _)| offset)))
            }
            reader::Start::Offset(offset) => old.cursor.take_read(offset),
            _ => None,
        }
    }
}

/// A reader that canceled its replay stream to go live. Its node keeps the
/// live topic grant until it cancels the subscription, its link session
/// ends, or the journal view fences every subscription.
#[derive(Debug)]
struct LiveReader {
    peer: NodeId,
    id: SubscriptionId,
    session: Option<LinkSessionId>,
}

pub(super) struct SharedReaders {
    local: NodeId,
    config: SharedReaderConfig,
    links: Links,
    /// Installed subscriptions. With `live`, at most
    /// `config.subscriptions`.
    slots: Vec<Slot>,
    live: Vec<LiveReader>,
    pool: PartitionReadBuffer,
    /// The shard's, where each message is written.
    buffers: Buffers,
    rejection: Option<Message>,
    next: usize,
    observed: Option<(Scope, JournalGeneration, Prefix)>,
    /// Generation of the links that every subscription was checked against.
    checked: Option<u64>,
    /// Registered by each visit before it checks reader state. Returned read
    /// arenas and payloads, also from transport threads, wake it.
    wake: Arc<AtomicWaker>,
    publication: publication::Publication,
    /// This partition's readers in its shard's grants, when a reader PUB
    /// admits subscriptions.
    grants: Option<grants::Granted>,
}

/// A buffer for one read at a time, of the size that `config` allows. `wake` is
/// called when a reader gives it back.
fn read_buffer(
    journal: &mut ReplicaJournal,
    config: SharedReaderConfig,
    wake: &Arc<AtomicWaker>,
) -> Result<PartitionReadBuffer, ActorError> {
    let max_payload_bytes = config.limits.envelope.max_payload_bytes;
    let buffer = journal.lease_append_buffer_with_limits(PipelineLimits {
        max_operations: 1,
        max_body_bytes: max_payload_bytes,
    })?;
    let limits = PartitionReadLimits {
        max_records: config.limits.max_records,
        max_parts: config.limits.max_parts,
        max_payload_bytes,
    };
    Ok(PartitionReadBuffer::new(buffer, limits, wake.clone()))
}

impl std::fmt::Debug for SharedReaders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedReaders")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl SharedReaders {
    pub(super) fn new(
        actor: &mut PartitionActor,
        config: SharedReaderConfig,
        links: Links,
        grants: Option<ShardGrants>,
        buffers: Buffers,
    ) -> Result<Self, ActorError> {
        let (group, local, _) = actor.native_identity();
        let (_, journal) = actor.read_access().ok_or(ActorError::StartupMismatch)?;
        let operation = journal.operation_limits();
        if !(1..=65536).contains(&config.subscriptions)
            || config.partition.as_bytes() == &[0; 16]
            || config.limits.max_records == 0
            || config.limits.max_records > operation.max_records
            || config.limits.max_parts == 0
            || config.limits.max_parts > operation.max_parts
            || config.limits.envelope.max_payload_bytes == 0
        {
            return Err(ActorError::Limits);
        }
        let wake = Arc::new(AtomicWaker::new());
        let pool = read_buffer(journal, config, &wake)?;
        let publication =
            publication::Publication::new(journal, config, buffers.clone(), wake.clone())?;
        Ok(Self {
            local,
            config,
            links,
            slots: Vec::new(),
            live: Vec::new(),
            pool,
            buffers,
            rejection: None,
            next: 0,
            observed: None,
            checked: None,
            wake,
            publication,
            grants: grants.map(|shard| {
                let mut topic = [0; 32];
                topic[..16].copy_from_slice(group.as_bytes());
                topic[16..].copy_from_slice(config.partition.as_bytes());
                grants::Granted::new(shard, topic)
            }),
        })
    }

    /// When a live message goes without waiting for the one before it.
    pub(super) fn next_deadline(&self) -> Option<Duration> {
        self.publication.next_deadline()
    }

    /// Whether a framed publication still waits for the dispatcher.
    pub(super) fn publishing(&self) -> bool {
        self.publication.waiting()
    }

    pub(super) fn supports(message: &Message) -> bool {
        envelope(message).is_some_and(|e| {
            matches!(
                e.opcode,
                Opcode::Subscribe | Opcode::Ack | Opcode::Unsubscribe
            )
        })
    }

    fn current(&self, peer: NodeId, envelope: Envelope) -> Option<Client> {
        self.links
            .get(peer)
            .filter(|link| {
                link.binding.kind == Kind::Client
                    && envelope.session == Some(link.binding.session)
                    && envelope.sender == peer
                    && link.remote.roles & ozzy_proto::handshake::CONSUMER != 0
            })
            .map(|link| Client { peer, link })
    }

    /// Drop what belongs to closed or replaced links. Links change rarely, and
    /// a partition may have hundreds of readers.
    fn discard_stale(&mut self) {
        // Read before the links, so a change meanwhile has them checked again.
        let generation = self.links.generation();
        if self.checked.replace(generation) == Some(generation) {
            return;
        }
        let links = &self.links;
        let before = (self.slots.len(), self.live.len());
        let current = |peer, session| {
            links
                .get(peer)
                .is_some_and(|link| Some(link.binding.session) == session)
        };
        self.slots
            .retain(|slot| current(slot.peer, slot.delivery.request.session));
        self.live.retain(|live| current(live.peer, live.session));
        if (self.slots.len(), self.live.len()) != before {
            self.slots_changed();
        }
        if self.rejection.as_ref().is_some_and(|message| {
            let Some(peer) = message
                .part_slice(0)
                .and_then(|bytes| bytes.try_into().ok())
                .map(NodeId::from_bytes)
            else {
                return true;
            };
            let envelope = envelope(message);
            envelope.is_none_or(|envelope| {
                self.links
                    .get(peer)
                    .is_none_or(|link| Some(link.binding.session) != envelope.session)
            })
        }) {
            self.rejection = None;
        }
    }
}

fn envelope(message: &Message) -> Option<Envelope> {
    let (_, frames) = message.routed_packet()?;
    decode_packet(&frames, ozzy_proto::EnvelopeLimits::default())
        .ok()
        .map(|packet| packet.envelope)
}
