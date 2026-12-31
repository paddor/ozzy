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
#[derive(Clone, Debug)]
pub struct SharedTopicWriterConfig {
    /// Request bounds, bounded by directional broker packet limits.
    pub limits: DataLimits,
    /// Use the runtime handle's whole-APPEND compressor (default LZ4).
    pub compress_payloads: bool,
    /// Uncompressed grouping target; a larger permitted record goes alone.
    pub batch_target_bytes: usize,
    /// Maximum caller handles, sharing independent partition-local sequences.
    pub max_producers: usize,
    /// Outstanding APPEND requests per partition, including partial replies.
    pub inflight_appends: usize,
    /// Admitted, unconfirmed payload bytes one producer handle may hold across
    /// all partitions; `send` waits for confirmations beyond it. A record larger
    /// than the bound still goes alone. `None` bounds each partition only.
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

    /// Zero intentional delay, adaptive compression, one caller, one request.
    /// Callers choose finite request limits compatible with their memory budget.
    pub fn new(limits: DataLimits) -> Self {
        Self {
            limits,
            compress_payloads: true,
            batch_target_bytes: (64 * 1024).min(limits.envelope.max_payload_bytes),
            max_producers: 1,
            inflight_appends: 1,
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

/// Local admission only. Observation cancellation never changes its identity.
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
    /// Wait for exact policy confirmation, never transport receipt.
    pub async fn confirmed(&self) -> Result<SharedTopicReceipt, WriterError> {
        self.pending
            .confirmed()
            .await
            .map(|record| self.receipt(record))
    }
    /// Inspect confirmation without waiting.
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
    /// Reopening an existing epoch needs explicit resume coordination instead.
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
    /// Bounded caller handle; cloning creates no socket or producer epoch.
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
    /// Choose a partition before assigning a sequence. Keys are not stored;
    /// absent keys stay on one partition until one batch target of keyless
    /// bytes went there, then move to another partition at random, starting
    /// where the producer identity hashes.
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
    pub fn flush(
        &self,
    ) -> impl std::future::Future<Output = Result<(), WriterError>> + Send + 'static + use<> {
        // Another handle may have written to partitions this one does not use
        // yet.
        let (own, added) = (self.state.flush(), self.next.flush());
        async move { own.await.and(added.await) }
    }
    /// Seal and drain every partition, including unused ones.
    pub async fn close(mut self) -> Result<(), WriterError> {
        // What another handle already has opened closes too.
        self.next.stop();
        let _ = self.adopt();
        self.state.close().await
    }
}
