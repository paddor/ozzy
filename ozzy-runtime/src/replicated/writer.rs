//! Pipelined native writer with bounded local admission and explicit confirmation.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use ozzy_proto::handshake::{self, Parameters};
use ozzy_proto::{MessageId, PartitionIncarnation, ProducerId};

use super::{AppendKey, DataLimits, Error, Policy, RetryPolicy};
use state::Shared;

mod batch;
pub(super) mod buffer_pool;
mod completion;
mod compression;
mod driver;
mod inbox;
mod payload;
pub(super) mod pending;
mod pipe;
mod progress;
mod record;
pub(super) mod reservation;
pub use reservation::SharedWriterReservation;
mod runtime;
pub use runtime::WriterRuntime;
mod state;
mod stats;
pub use record::RecordInput;
pub use stats::WriterStats;

/// Hard SDK ceiling for records in one transparent APPEND group.
pub const MAX_APPEND_RECORDS: usize = 2048;

/// Largest producer sequence a writer admits. The bit above it seals admission.
pub const MAX_SEQUENCE: u64 = state::SEALED - 2;

/// Minimum raw payload size for default whole-APPEND LZ4 compression.
pub const PAYLOAD_COMPRESSION_THRESHOLD: usize = ozzy_proto::append::ADAPTIVE_LZ4_THRESHOLD;

/// Zstd level that `WriterRuntime::with_zstd` selects.
pub const ZSTD_LEVEL: i32 = -4;

/// One preprovisioned producer and its bounded outstanding window on one
/// partition. Most clients use [`SharedTopicWriter`] instead, which makes one
/// of these for each partition.
///
/// [`SharedTopicWriter`]: super::SharedTopicWriter
#[derive(Debug, Clone)]
pub struct WriterConfig {
    /// Required confirmation boundary. Must match the broker's configured policy.
    pub policy: Policy,
    /// Exact registered partition incarnation, shared by all confirmation modes.
    pub partition: PartitionIncarnation,
    /// Existing nonzero partition ownership fence.
    pub owner_epoch: u64,
    /// Existing authorized producer identity.
    pub producer_id: ProducerId,
    /// Nonzero producer fencing epoch. `open_shared` requires a fresh epoch one.
    pub producer_epoch: u64,
    /// First sequence to submit, at most `MAX_SEQUENCE`. Recovered callers must
    /// preserve unresolved IDs.
    pub next_sequence: u64,
    /// Hard protocol request limits, bounded by directional broker packet limits.
    pub limits: DataLimits,
    /// Compress eligible APPEND payloads with the runtime handle's codec (default LZ4).
    /// Disable it to send raw APPENDs over a compressed transport. The broker
    /// may still pack a fresh raw APPEND before replication and storage.
    pub compress_payloads: bool,
    /// Uncompressed APPEND payload target. A larger permitted record goes alone.
    /// This is not a record-size limit. A batch that reaches it may pipeline
    /// behind unconfirmed APPENDs; a partial batch waits for their confirmation.
    pub batch_target_bytes: usize,
    /// Maximum concurrent producer handles. All handles share bounded admission.
    pub max_producers: usize,
    /// Maximum APPEND requests awaiting full confirmation across all handles.
    /// At least 1, at most [`ozzy_proto::append::RETAINED_APPENDS`].
    /// Partial confirmations keep their request slot occupied. Only
    /// full batches and flushes use more than one slot.
    /// Separate from finite producer inboxes and OMQ transport queues.
    pub inflight_appends: usize,
}

impl WriterConfig {
    pub(crate) fn validate_shared(&self) -> Result<(), WriterError> {
        self.parameters_with_local_group(true).map(|_| ())
    }

    fn transport_backing_bytes(&self) -> usize {
        reservation::transport_backing_bytes(self.limits)
    }

    /// Records one producer handle may admit before request packing.
    /// One ready request keeps the pipeline supplied without multiplying
    /// prefetch latency by the number of requests awaiting confirmation.
    pub(super) fn lane_records(&self) -> usize {
        self.limits.max_records.max(1024)
    }

    /// Payload and multipart-table bytes one handle may admit before packing.
    /// One ready request plus an intact lookahead record and their part tables.
    pub(super) fn lane_bytes(&self) -> usize {
        // Validation rejects configurations whose intake overflows.
        reservation::intake_bytes(self.limits, self.batch_target_bytes).unwrap_or(usize::MAX)
    }

    fn parameters_with_local_group(&self, local_group: bool) -> Result<Parameters, WriterError> {
        let target_valid = self.partition.as_bytes() != &[0; 16]
            && (self.policy == Policy::QuorumDurable
                || local_group && self.policy == Policy::LocalDurable);
        if !target_valid
            || self.producer_id.as_bytes() == &[0; 16]
            || self.owner_epoch == 0
            || self.producer_epoch == 0
            || self.next_sequence > MAX_SEQUENCE
            || self.limits.max_records == 0
            || self.batch_target_bytes == 0
            || reservation::intake_bytes(self.limits, self.batch_target_bytes)
                .and_then(|bytes| bytes.checked_mul(self.max_producers))
                .is_none()
            || self.max_producers == 0
            || !(1..=ozzy_proto::append::RETAINED_APPENDS).contains(&self.inflight_appends)
            || self
                .limits
                .max_records
                .max(1024)
                .checked_mul(self.inflight_appends)
                .and_then(|records| records.checked_mul(self.max_producers))
                .is_none()
        {
            return Err(WriterError::Configuration);
        }
        let mut parameters = Parameters::streaming(self.limits, handshake::PRODUCER)
            .map_err(|_| WriterError::Configuration)?;
        parameters.capabilities |= handshake::OWNER_ROUTING;
        parameters.required_capabilities |= handshake::OWNER_ROUTING;
        Ok(parameters)
    }
}

/// A record confirmed under its exact configured owner policy, not processing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordReceipt {
    /// Exact partition incarnation selected before record admission.
    pub partition: PartitionIncarnation,
    /// Original owner fence.
    pub owner_epoch: u64,
    /// Stable producer identity; `first_sequence` identifies this one record.
    pub key: AppendKey,
    /// Original application record identity.
    pub message_id: MessageId,
    /// Stable partition offset; the schedule sequence of a scheduled record,
    /// which gets its offset at release.
    pub offset: u64,
    /// Whether this attempt stored, reused, or scheduled the record.
    pub disposition: ozzy_proto::append::AppendDisposition,
    /// Exact confirmation boundary requested by this writer.
    pub policy: Policy,
}

/// Writer failure. An admitted but unconfirmed record may still have been stored.
///
/// `RecordLimits`, `DueTime`, and `ProducerLimit` refuse one call and leave the
/// writer usable. The others end it: open another one.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum WriterError {
    /// Payload encoder failed before transmission.
    #[error("payload compression failed")]
    Compression,
    /// An internal inproc link stopped before admitted work completed.
    #[error("SDK inproc pipeline stopped")]
    Pipeline,
    /// Invalid startup identity, limits, or retry policy. From a send: the
    /// producer used up its sequences.
    #[error("invalid streaming writer configuration")]
    Configuration,
    /// As many handles of this producer exist as its `max_producers` permits.
    #[error("streaming writer producer lane limit reached")]
    ProducerLimit,
    /// Zero message identity, no parts, or a record larger than the writer's
    /// or the brokers' limits. The record was not admitted.
    #[error("invalid record or streaming writer limit exceeded")]
    RecordLimits,
    /// A due time later than the topic's maximum delay, or any on a topic
    /// without delay. The record was not admitted.
    #[error("the due time is later than the topic allows, or the topic has no delay")]
    DueTime,
    /// A handle closed the writer, or its last handle was dropped. A record
    /// that was pending then has an unknown outcome.
    #[error("streaming writer closed; unresolved outcomes remain unknown")]
    Closed,
    /// Terminal driver cause, not a rejection verdict for every pending record.
    /// Confirmed prefixes remain successful; other outcomes remain unknown.
    /// [`Error::Rejected`] carries a broker's final refusal: code 6 when
    /// another writer took this producer over, or it was idle for too long.
    /// A refusal to open the producer comes as [`Error::SharedLink`].
    #[error("streaming writer failed: {0}")]
    Failed(Arc<Error>),
}

impl From<Error> for WriterError {
    fn from(error: Error) -> Self {
        match error {
            Error::Configuration => Self::Configuration,
            error => Self::Failed(Arc::new(error)),
        }
    }
}

/// Independent confirmation observation. Dropping it does not cancel delivery.
/// It retains only identity and shared progress, never record payload storage.
#[derive(Debug)]
pub struct PendingRecord {
    progress: Arc<state::Progress>,
    completion: state::Completion,
    sequence: u64,
}

impl PendingRecord {
    /// Assigned producer sequence, stable through all retries.
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Wait for the exact configured policy. No per-record task is spawned.
    /// One observer per record is woken only by its own confirmation;
    /// simultaneous observers of the same record share the broadcast.
    ///
    /// Has no timeout of its own, and is cancel safe. On an error the record
    /// may have been stored nevertheless.
    pub async fn confirmed(&self) -> Result<RecordReceipt, WriterError> {
        let target = self.sequence() + 1;
        match self.progress.observe(target) {
            Some(result) => result?,
            None => match self.completion.watch() {
                Some(watch) => self.progress.wait_watched(target, &watch).await?,
                None => self.progress.wait(target).await?,
            },
        }
        Ok(self.receipt())
    }

    /// Observe completion without registering a waiter or blocking admission.
    pub fn try_confirmed(&self) -> Option<Result<RecordReceipt, WriterError>> {
        self.progress
            .observe(self.sequence() + 1)
            .map(|result| result.map(|()| self.receipt()))
    }

    fn receipt(&self) -> RecordReceipt {
        self.progress.receipt(
            self.sequence,
            self.completion.message_id(),
            self.completion.offset(),
            self.completion.disposition(),
        )
    }
}

/// Continuous native writer over existing broker PEER endpoints.
///
/// One driver owns network progress and retries independently of application
/// polling. `send` confirms only local admission; `confirmed` and `flush` wait
/// for the exact configured policy. No durable outbox is supplied. Dropping the last owner stops
/// the driver, while already confirmed observations remain successful.
#[derive(Debug)]
pub struct Writer {
    shared: Arc<Shared>,
    sender: state::Sender,
}

impl Writer {
    /// Reuse a topic's broker sockets for one already opened partition-local
    /// writer epoch. Admission, transparent batching, compression, and retry
    /// identity use the shared driver. Routing interest
    /// starts only when the first record is admitted.
    pub async fn connect_shared(
        routes: &super::TopicRoutes,
        number: u32,
        config: WriterConfig,
        retry: RetryPolicy,
    ) -> Result<Self, WriterError> {
        Self::start_shared(routes, number, config, retry, false).await
    }

    /// Lazily open a fresh partition-local producer after its first record is
    /// admitted. Epoch must be one and the first sequence zero. Opening uses a
    /// stable operation ID through reconnect and leader change; no APPEND is
    /// transmitted until opening reaches the topic's confirmation boundary.
    /// A broker that refuses the producer thus fails its first records, not
    /// this call.
    pub async fn open_shared(
        routes: &super::TopicRoutes,
        number: u32,
        config: WriterConfig,
        retry: RetryPolicy,
    ) -> Result<Self, WriterError> {
        if config.producer_epoch != 1 || config.next_sequence != 0 {
            return Err(WriterError::Configuration);
        }
        Self::start_shared(routes, number, config, retry, true).await
    }

    /// Check `config` against the topic, reserve its room on the links, and
    /// start its driver on the owner thread of `routes`. The admission state
    /// is made there too, and comes back in the returned handle. With `open`,
    /// the driver creates the producer before its first APPEND.
    async fn start_shared(
        routes: &super::TopicRoutes,
        number: u32,
        mut config: WriterConfig,
        retry: RetryPolicy,
        open: bool,
    ) -> Result<Self, WriterError> {
        retry.validate()?;
        let partition = routes
            .metadata()
            .partition(number)
            .ok_or(WriterError::Configuration)?;
        config.limits = broker_limits(routes.links(), &partition.members, config.limits);
        let local = partition.members.len() == 1;
        config.parameters_with_local_group(local)?;
        if config.partition != partition.incarnation
            || config.policy != routes.metadata().policy()
            || !matches!(partition.members.len(), 1 | 3)
        {
            return Err(WriterError::Configuration);
        }
        let reservation =
            super::broker_links::append::Connection::writer_reservation(routes.links(), &config)
                .ok_or(WriterError::Configuration)?;
        let operation = open
            .then(|| routes.links().next_request())
            .transpose()
            .map_err(Error::from)?
            .map(|id| ozzy_proto::OperationId::from_bytes(*id.as_bytes()));
        let routes = routes.clone();
        let runtime = routes.links().runtime().clone();
        runtime
            .driver()
            .clone()
            .spawn(async move {
                let connection = super::broker_links::append::Connection::new(
                    routes.links().clone(),
                    reservation.reply_slots,
                    reservation.writer_bytes,
                    reservation.request_bytes,
                )
                .map_err(Error::from)?;
                let capacity = config.lane_records();
                let (writer, shared) = Shared::open_reserved(
                    runtime,
                    config,
                    routes.metadata().max_delay_millis(),
                    capacity,
                    Some(connection.reservation()),
                );
                let target = driver::Target {
                    routes,
                    number,
                    retry,
                };
                runtime::spawn_local(driver::run_shared(shared, connection, target, operation))
                    .ok_or(Error::SharedLink(super::BrokerLinkError::Closed))?;
                Ok(writer)
            })
            .await
            .map_err(|_| WriterError::Pipeline)?
    }

    /// Pending bytes `record` charges: payload plus any multipart length table.
    pub(super) fn pending_bytes(record: &RecordInput) -> usize {
        let (parts, bytes) = record.parts().fold((0, 0), |(parts, bytes), part| {
            (parts + 1, bytes + part.len())
        });
        state::admission_bytes(bytes, parts)
    }

    /// Charge this handle's later admissions to a producer handle's budget.
    pub(super) fn charge(&mut self, budget: std::sync::Arc<pending::PendingBudget>) {
        self.sender.charge(budget);
    }

    pub(super) fn batch_target_bytes(&self) -> usize {
        self.shared.config.batch_target_bytes
    }

    #[cfg(test)]
    fn admit(
        &mut self,
        record: &mut RecordInput,
        bytes: usize,
    ) -> Option<Result<PendingRecord, WriterError>> {
        self.shared.admit(&mut self.sender, record, bytes)
    }

    /// Register a producer handle sharing bounded typed SDK intake.
    /// Move one handle to each producing task or thread.
    #[allow(
        deprecated,
        reason = "Atomic::try_update requires Rust 1.95; MSRV is 1.93"
    )]
    pub fn try_clone(&self) -> Result<Self, WriterError> {
        if self.shared.sealed() {
            return Err(WriterError::Closed);
        }
        self.shared
            .producers
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.shared.config.max_producers).then(|| n + 1)
            })
            .map_err(|_| WriterError::ProducerLimit)?;
        Ok(Self {
            shared: self.shared.clone(),
            sender: match self.sender.try_clone() {
                Ok(sender) => sender,
                Err(error) => {
                    self.shared.producers.fetch_sub(1, Ordering::AcqRel);
                    return Err(error);
                }
            },
        })
    }

    /// Snapshot actual protocol request sizes, including retries since creation.
    /// These diagnostics are not confirmation or transport-receipt evidence.
    pub fn stats(&self) -> WriterStats {
        self.shared.stats.snapshot()
    }

    /// Wait for bounded local admission and assign one sequence. Cancellation
    /// before admission assigns nothing; dropping the returned handle only stops
    /// observation. Waiting immediately on each handle deliberately serializes work.
    pub async fn send(&mut self, mut record: RecordInput) -> Result<PendingRecord, WriterError> {
        self.send_input(&mut record).await
    }

    /// Topic adapters keep the input in their outer future instead of moving
    /// inline payloads through each private admission future.
    pub(super) async fn send_input(
        &mut self,
        record: &mut RecordInput,
    ) -> Result<PendingRecord, WriterError> {
        let size = self.shared.validate(record)?;
        let retained = state::admission_bytes(size, record.parts().len());
        loop {
            if let Some(result) = self.shared.admit(&mut self.sender, record, size) {
                return result;
            }
            // Capture after rolling back any temporary reservation, then recheck
            // availability. Otherwise our own capacity notification could spin.
            let seen = self.shared.capacity.generation();
            if self.shared.sealed() || self.shared.inbox.available(retained) {
                continue;
            }
            self.shared.capacity.changed_after(seen).await;
        }
    }

    /// Capture all records admitted before this call, even before first polling.
    /// Partial batches are sent at once. The future waits for the confirmation
    /// of every captured record, without a timeout; dropping it cancels nothing.
    pub fn flush(
        &self,
    ) -> impl std::future::Future<Output = Result<(), WriterError>> + Send + 'static + use<> {
        let progress = self.shared.progress.clone();
        let target = self.shared.next_sequence();
        self.shared
            .flush_through
            .fetch_max(target, Ordering::AcqRel);
        self.shared.work.mark();
        async move { progress.wait(target).await }
    }

    /// Seal all producer lanes, confirm their captured prefix, then stop the driver.
    /// Canceling close leaves admission sealed. Dropping the last handle stops
    /// the driver; dropping one clone leaves the other handles running.
    pub async fn close(self) -> Result<(), WriterError> {
        // Sealing and ticket assignment share one atomic, so every sequence
        // below the flushed prefix was assigned before the seal and is pushed
        // by its publisher without waiting.
        self.shared.seal();
        let result = self.flush().await;
        self.shared.stop.close();
        self.shared.finished.closed().await;
        result
    }
}

/// `limits` within what each member takes, so that admission refuses a record
/// the brokers cannot take instead of the driver failing on it. One deployment
/// gives every broker the same limits. Members the client has not reached yet
/// are skipped; the topic lookup reached one.
fn broker_limits(
    links: &super::BrokerLinks,
    members: &[ozzy_proto::NodeId],
    limits: DataLimits,
) -> DataLimits {
    members
        .iter()
        .filter_map(|&member| links.receive_limits(member))
        .fold(limits, DataLimits::intersection)
}

impl Drop for Writer {
    fn drop(&mut self) {
        if self.shared.producers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.fail(WriterError::Closed);
            self.shared.stop.close();
        }
    }
}

#[cfg(test)]
mod tests;
