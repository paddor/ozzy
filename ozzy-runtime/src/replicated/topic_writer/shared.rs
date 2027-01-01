//! Native topic writers over checked numeric metadata and shared broker links.

use super::{
    Partition, Partitions, PendingRecord, ProducerIdentity, RecordInput, RecordReceipt,
    RetryPolicy, TopicSelection, TopicWriterError, Writer, WriterConfig, WriterError,
};
use crate::{
    replicated::{BrokerLinks, DataLimits, TopicRoutes, WriterStats},
    topic_metadata::TopicMetadata,
};
use ozzy_proto::{MessageId, ProducerId, TopicId};

mod attachment;
mod growth;
mod session;
use attachment::Opening;
use growth::Step;
use std::sync::Arc;

/// Protocol and admission bounds per logical partition writer. The broker-link
/// owner's aggregate limits include all these unused queues and active frames.
///
/// Every field but `pending_bytes` and `compress_payloads` decides how much
/// room a partition writer takes in the links' [`AppendLinkLimits`]. Set them
/// before sizing those with [`Self::link_reservation`]: a writer that does not
/// fit fails to open.
///
/// [`AppendLinkLimits`]: crate::replicated::AppendLinkLimits
#[derive(Clone, Debug)]
pub struct SharedTopicWriterConfig {
    /// Bounds of one APPEND request and of each record in it. The smaller of
    /// these and what the brokers take applies.
    pub limits: DataLimits,
    /// Compress an APPEND payload where that makes it smaller, with LZ4 or the
    /// codec chosen on the [`WriterRuntime`](crate::replicated::WriterRuntime)
    /// that the links were connected with. Default: on.
    pub compress_payloads: bool,
    /// Uncompressed bytes at which a batch is full; a larger permitted record
    /// goes alone. A batch never waits to get full while nothing of its
    /// partition is unconfirmed. Default: 64 KiB, or the largest payload
    /// `limits` permits if that is less.
    pub batch_target_bytes: usize,
    /// Most handles of one producer at a time, counting the first: with the
    /// default of 1, [`SharedTopicWriter::try_clone`] fails.
    pub max_producers: usize,
    /// APPEND requests awaiting confirmation per partition, 1 to 64. Only full
    /// batches and flushes use more than one, so this matters to a partition
    /// that gets a batch sooner than it confirms one. Default: 4.
    pub inflight_appends: usize,
    /// Admitted, unconfirmed payload bytes one producer handle may hold across
    /// all partitions; `send` waits for confirmations beyond it. A record larger
    /// than the bound still goes alone. `None`, the default, bounds each
    /// partition only. Each clone has a bound of its own.
    pub pending_bytes: Option<usize>,
}

impl SharedTopicWriterConfig {
    /// A fresh producer's writer: epoch 1 from sequence 0. Resumed writers
    /// replace both with the broker's.
    fn writer(
        &self,
        partition: ozzy_proto::PartitionIncarnation,
        producer_id: ProducerId,
        policy: ozzy_proto::append::Policy,
    ) -> WriterConfig {
        WriterConfig {
            policy,
            partition,
            owner_epoch: 1,
            producer_id,
            producer_epoch: 1,
            next_sequence: 0,
            limits: self.limits,
            compress_payloads: self.compress_payloads,
            batch_target_bytes: self.batch_target_bytes,
            max_producers: self.max_producers,
            inflight_appends: self.inflight_appends,
        }
    }

    /// Shared-link storage per partition writer, including unused capacity.
    /// `reply_metadata_bytes` is the SDK owner's advertised receive bound.
    /// Reserve every partition's `idle_bytes`, admitted requests separately,
    /// and one extra `request_bytes` for writer opening progress. Overflow or
    /// empty windows return `None`. This reserves local SDK storage only.
    pub fn link_reservation(
        &self,
        reply_metadata_bytes: usize,
    ) -> Option<crate::replicated::SharedWriterReservation> {
        crate::replicated::writer::reservation::Bounds {
            limits: self.limits,
            batch_target_bytes: self.batch_target_bytes,
            max_producers: self.max_producers,
            inflight_appends: self.inflight_appends,
        }
        .reservation(reply_metadata_bytes)
    }

    /// Zero intentional delay, adaptive compression, one caller, four requests.
    /// Callers choose finite request limits compatible with their memory budget.
    pub fn new(limits: DataLimits) -> Self {
        Self {
            limits,
            compress_payloads: true,
            batch_target_bytes: (64 * 1024).min(limits.envelope.max_payload_bytes),
            max_producers: 1,
            inflight_appends: 4,
            pending_bytes: None,
        }
    }
}

/// Open a named topic and submit records by optional key or explicit partition. One
/// logical identity spans its partitions; epochs and sequences remain local to
/// each partition. No partition socket or application-built batch is created.
///
/// A topic can get more partitions while the writer is open. It notices within
/// seconds and has [`Self::send`] choose among all of them from then on, so a
/// key can move to another partition.
///
/// Records are batched and sent in the background, whether or not anybody
/// waits for their confirmation. Dropping the last handle stops that: records
/// not sent yet are dropped, and those without a confirmation have an unknown
/// outcome. Use [`Self::close`] first, or [`Self::flush`].
///
/// A broker forgets a producer that wrote nothing to a partition for the
/// topic's `producer_idle_secs`, 7 days by default. The next record there then
/// ends the writer of that partition, as if another producer had fenced it.
pub struct SharedTopicWriter {
    routes: TopicRoutes,
    opening: Arc<Opening>,
    state: Partitions,
    /// What comes after the partitions this handle writes to.
    next: Arc<Step>,
}

impl std::fmt::Debug for SharedTopicWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedTopicWriter")
            .field("topic", &self.metadata().name())
            .field("producer", &self.producer())
            .field("partitions", &self.metadata().partition_count())
            .finish_non_exhaustive()
    }
}

/// Stable topic and numeric destination with the exact record confirmation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedTopicReceipt {
    /// Persistent topic identity, distinct after topic recreation.
    pub topic: TopicId,
    /// Frozen numeric partition, in broker metadata order.
    pub partition: u32,
    /// Exact offset, retry identity, and configured confirmation boundary.
    pub record: RecordReceipt,
}

/// An admitted record: it has its partition and sequence, but may not be sent
/// or stored yet. Dropping this stops observing it and cancels nothing.
#[derive(Debug)]
pub struct SharedTopicPendingRecord {
    topic: TopicId,
    partition: u32,
    pending: PendingRecord,
}

impl SharedTopicPendingRecord {
    /// Persistent destination, already fixed before sequence assignment.
    pub fn topic(&self) -> TopicId {
        self.topic
    }
    /// Numeric destination, already fixed before sequence assignment.
    pub fn partition(&self) -> u32 {
        self.partition
    }
    /// Independent partition-local producer sequence.
    pub fn sequence(&self) -> u64 {
        self.pending.sequence()
    }
    /// Wait until the record is stored as the topic's policy asks: durable on
    /// the one broker, or on two of three. Says nothing of its processing by a
    /// consumer.
    ///
    /// Has no timeout of its own: the writer sends the record again across lost
    /// connections and leader changes until it is confirmed or the writer
    /// ends. Cancel safe: a canceled wait withdraws nothing, and a later call
    /// still gets the result.
    ///
    /// # Errors
    ///
    /// Each one means that the writer of this partition ended. The record may
    /// have been stored nevertheless, so sending it again can store it twice,
    /// unless the topic deduplicates by [`MessageId`].
    pub async fn confirmed(&self) -> Result<SharedTopicReceipt, WriterError> {
        self.pending
            .confirmed()
            .await
            .map(|record| self.receipt(record))
    }
    /// [`Self::confirmed`] without waiting: `None` while it is undecided.
    pub fn try_confirmed(&self) -> Option<Result<SharedTopicReceipt, WriterError>> {
        self.pending
            .try_confirmed()
            .map(|result| result.map(|record| self.receipt(record)))
    }
    fn receipt(&self, record: RecordReceipt) -> SharedTopicReceipt {
        SharedTopicReceipt {
            topic: self.topic,
            partition: self.partition,
            record,
        }
    }
}

impl SharedTopicWriter {
    /// Look up a named topic and generate a fresh writer identity using the
    /// broker-link owner's injected identity source. Idle partitions send no
    /// producer openings or routing registrations.
    ///
    /// Waits for the lookup, at most the links' `request_timeout`. The producer
    /// is opened at a partition's leader only with the first record for it, so
    /// a broker's refusal to let this client write shows there, not here.
    pub async fn open(
        links: &BrokerLinks,
        name: &str,
        config: SharedTopicWriterConfig,
        retry: RetryPolicy,
    ) -> Result<Self, TopicWriterError> {
        let producer = ProducerId::from_bytes(*links.next_request()?.as_bytes());
        Self::open_with_producer(links, name, producer, config, retry).await
    }

    /// Use a caller-selected fresh identity, for trusted provisioning or tests.
    /// Reopening an existing epoch needs explicit resume coordination instead:
    /// see [`Self::resume`]. Like [`Self::open`], this does not ask the
    /// partitions' leaders, so they refuse an identity that exists already only
    /// with the first record.
    pub async fn open_with_producer(
        links: &BrokerLinks,
        name: &str,
        producer: ProducerId,
        config: SharedTopicWriterConfig,
        retry: RetryPolicy,
    ) -> Result<Self, TopicWriterError> {
        if producer.as_bytes() == &[0; 16] {
            return Err(TopicWriterError::Configuration);
        }
        let metadata = links.topic(name).await?;
        let routes = links.routes(metadata).await?;
        // Grow only after each owner's aggregate reservation succeeds. An
        // untrusted large topic cannot preallocate an uncharged writer array.
        let mut entries = Vec::new();
        for number in 0..routes.metadata().partition_count() {
            let number = u32::try_from(number).map_err(|_| TopicWriterError::Configuration)?;
            let partition = routes
                .metadata()
                .partition(number)
                .ok_or(TopicWriterError::Configuration)?;
            let target = partition.incarnation;
            let writer = Writer::open_shared(
                &routes.writer_routes().await?,
                number,
                config.writer(target, producer, routes.metadata().policy()),
                retry,
            )
            .await?;
            entries.push(Partition {
                number,
                target,
                writer,
            });
        }
        let opening = Opening {
            producer,
            config,
            retry,
        };
        Ok(Self::new(routes, opening, entries))
    }

    fn new(routes: TopicRoutes, opening: Opening, entries: Vec<Partition>) -> Self {
        let seed = routes.metadata().partitioner_seed();
        let pending = opening.config.pending_bytes;
        Self {
            routes,
            state: Partitions::new(entries, seed, opening.producer, pending),
            opening: Arc::new(opening),
            next: Arc::default(),
        }
    }

    /// Checked identity, configuration, and numeric order of the partitions
    /// this handle writes to.
    pub fn metadata(&self) -> &TopicMetadata {
        self.routes.metadata()
    }
    /// One logical identity shared by every partition-local writer session.
    pub fn producer(&self) -> ProducerId {
        self.opening.producer
    }
    /// Save this token once for resume or explicit takeover after a crash.
    pub fn identity(&self) -> ProducerIdentity {
        ProducerIdentity {
            topic: self.metadata().id(),
            producer: self.producer(),
        }
    }
    /// Snapshot APPEND admissions for one numeric partition, including retries
    /// and unconfirmed transmissions. Clones share counters. Unknown partitions
    /// return `None`; these statistics never establish confirmation evidence.
    pub fn partition_stats(&self, number: u32) -> Option<WriterStats> {
        self.state
            .entries
            .get(number as usize)
            .map(|partition| partition.writer.stats())
    }
    /// One more handle of the same producer, to send from another task. It
    /// creates no socket or producer epoch, and continues the same sequences.
    ///
    /// # Errors
    ///
    /// [`TopicWriterError::Writer`] with [`WriterError::ProducerLimit`] when
    /// `max_producers` handles exist, which is 1 by default, and with
    /// [`WriterError::Closed`] once a handle closed or a partition failed.
    pub fn try_clone(&self) -> Result<Self, TopicWriterError> {
        Ok(Self {
            routes: self.routes.clone(),
            opening: self.opening.clone(),
            state: self.state.try_clone()?,
            next: self.next.clone(),
        })
    }
    /// Copy one part like [`RecordInput::copy_from_slice`], into a slice of
    /// one of this handle's reused 64 KiB buffers instead of an allocation of
    /// its own. A buffer returns to the handle once every record in it is
    /// confirmed or dropped. The handle keeps at most its pending bytes of
    /// buffers, 4 MiB without a pending bound; beyond that, and for parts over
    /// 16 KiB, a copy gets its own allocation.
    pub fn copy_record(&mut self, message_id: MessageId, bytes: &[u8]) -> RecordInput {
        self.state.copy_record(message_id, bytes)
    }
    /// Copy several parts like [`Self::copy_record`], one after the other into
    /// one payload. Readers get them back as the parts they are here.
    pub fn copy_parts(&mut self, message_id: MessageId, parts: &[&[u8]]) -> RecordInput {
        self.state.copy_parts(message_id, parts)
    }
    /// Choose a partition before assigning a sequence. Keys are not stored;
    /// absent keys stay on one partition until one batch target of keyless
    /// bytes went there, then move to another partition at random, starting
    /// where the producer identity hashes.
    ///
    /// Returns once the record is admitted to this client's memory. That
    /// neither sends nor stores it: await [`SharedTopicPendingRecord::confirmed`]
    /// for that. To use the batching, keep sending before earlier records are
    /// confirmed. A full writer makes this wait, without a timeout: first for
    /// `pending_bytes`, then for the partition's own intake. Canceling the wait
    /// assigns nothing and leaves no trace.
    ///
    /// # Errors
    ///
    /// The record was not admitted. What to do next depends on the error:
    ///
    /// - [`TopicWriterError::Send`] with [`WriterError::RecordLimits`] or
    ///   [`WriterError::DueTime`] refuses this record alone.
    /// - [`TopicWriterError::Send`] with any other cause: the writer of this
    ///   partition ended, and each later send to it fails too. Other partitions
    ///   go on. To write to it again, open another writer, or
    ///   [`Self::resume`] this producer once this writer is gone.
    /// - [`TopicWriterError::Broker`]: the topic got more partitions than this
    ///   client has room for. Later sends fail too, to any partition.
    pub async fn send(
        &mut self,
        mut record: RecordInput,
        key: Option<&[u8]>,
    ) -> Result<SharedTopicPendingRecord, TopicWriterError> {
        let selection = key.map_or(TopicSelection::Keyless, TopicSelection::Key);
        self.send_selected(&mut record, selection).await
    }
    /// Admit one record to an exact numeric partition, without hashing or
    /// fallback. Unknown partitions fail before admission or sequence assignment.
    ///
    /// Uses the same partition-local sequences, batches, and confirmation as
    /// [`Self::send`]. Canceling before admission assigns nothing; retries keep
    /// this destination across leader changes. Explicit sends do not select a
    /// sticky partition and do not move it.
    ///
    /// # Errors
    ///
    /// As for [`Self::send`], and [`TopicWriterError::UnknownPartition`] for a
    /// number that the topic does not have, or that this handle has not learned
    /// of yet.
    pub async fn send_to_partition(
        &mut self,
        mut record: RecordInput,
        partition: u32,
    ) -> Result<SharedTopicPendingRecord, TopicWriterError> {
        self.send_selected(&mut record, TopicSelection::Partition(partition))
            .await
    }
    async fn send_selected(
        &mut self,
        record: &mut RecordInput,
        selection: TopicSelection<'_>,
    ) -> Result<SharedTopicPendingRecord, TopicWriterError> {
        self.grow()?;
        let (number, pending) = self.state.send(record, selection).await?;
        Ok(SharedTopicPendingRecord {
            topic: self.metadata().id(),
            partition: number,
            pending,
        })
    }
    /// Capture all admitted partition prefixes before polling. Each partition
    /// keeps independent progress while other partitions wait for confirmation.
    ///
    /// The future waits until every record admitted before this call is
    /// confirmed, also those of other handles, and has partial batches sent at
    /// once. It has no timeout. Dropping it cancels nothing. An error is that
    /// of one failed partition: the pending records tell which ones were
    /// confirmed.
    pub fn flush(
        &self,
    ) -> impl std::future::Future<Output = Result<(), WriterError>> + Send + 'static + use<> {
        // Another handle may have written to partitions this one does not use
        // yet.
        let (own, added) = (self.state.flush(), self.next.flush());
        async move { own.await.and(added.await) }
    }
    /// Seal and drain every partition, including unused ones.
    ///
    /// Ends the writer for every handle: their sends fail from then on. Waits,
    /// without a timeout, until each admitted record is confirmed or its
    /// partition's writer failed. Nothing happens before the first poll. A
    /// canceled close leaves the writer sealed; with the last handle gone, the
    /// records it did not confirm have an unknown outcome.
    pub async fn close(mut self) -> Result<(), WriterError> {
        // What another handle already has opened closes too.
        self.next.stop();
        let _ = self.adopt();
        self.state.close().await
    }
}
