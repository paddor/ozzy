//! The gateway's Ozzy producers: one topic writer per Kafka topic, shared
//! by every connection of the gateway's thread.
//!
//! Connections take turns admitting a batch, so the records of one batch
//! stay together. They wait for confirmation outside their turn.
//!
//! A batch's decoded records count against the gateway's decoded bytes
//! from before they are decoded until they are confirmed.

use crate::api::{error, sentinel};
use crate::batch::{Batch, Codec, Invalid, Record};
use crate::record;
use crate::routes;
use bytes::Bytes;
use ozzy::{
    BrokerLinks, MessageId, RecordInput, RetryPolicy, SharedTopicPendingRecord, SharedTopicWriter,
    SharedTopicWriterConfig, TopicId, TopicWriterError, WriterError,
};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

/// How the gateway appends.
#[derive(Debug, Clone)]
pub struct Producing {
    /// Bounds and batching of each topic's writer.
    pub writer: SharedTopicWriterConfig,
    /// Timeouts and backoff of each topic's writer.
    pub retry: RetryPolicy,
    /// Partitions of all topics with an open writer. The links must have
    /// room for a writer of each.
    pub partitions: usize,
    /// Longest wait for a request's confirmations, whatever it asks for.
    pub wait: Duration,
    /// Most bytes one batch's records take decoded. A larger batch is
    /// refused as too large, which a producer answers by splitting it.
    pub batch_bytes: usize,
    /// Most records in one batch, refused the same way.
    pub batch_records: usize,
    /// Decoded bytes all batches hold at once, with a fixed cost per
    /// record. A batch that does not fit waits.
    pub decoded_bytes: usize,
}

impl Producing {
    /// What a batch of `records` records and `bytes` decoded bytes counts
    /// against [`Producing::decoded_bytes`]: the bytes, and per record its
    /// decoded form, its input, and its pending confirmation.
    const fn charge(records: usize, bytes: usize) -> usize {
        const RECORD: usize = size_of::<Record<'static>>()
            + size_of::<RecordInput>()
            + size_of::<SharedTopicPendingRecord>()
            + 64;
        bytes.saturating_add(records.saturating_mul(RECORD))
    }

    /// The decoded bytes to give the gateway: enough for the largest
    /// batch it takes.
    fn decoded_budget(&self) -> usize {
        let largest = Self::charge(self.batch_records, self.batch_bytes);
        self.decoded_bytes.max(largest).min(Semaphore::MAX_PERMITS)
    }
}

/// One topic's writer, and the turn to admit to it.
type Shared = Rc<Mutex<SharedTopicWriter>>;

/// How long a writer that no request uses may take to close.
const CLOSING: Duration = Duration::from_secs(1);

/// A partition this gateway's broker leads.
#[derive(Debug, Clone, Copy)]
pub struct Led {
    /// The topic that has the name now.
    pub topic: TopicId,
    /// Its number in its topic.
    pub number: u32,
    /// How many partitions its topic has.
    pub partitions: usize,
}

/// The writer of one topic.
#[derive(Debug)]
struct Open {
    writer: Shared,
    /// The topic that had the name when it was opened.
    topic: TopicId,
    /// How many partitions the topic had when a batch last asked for it.
    partitions: Cell<usize>,
    /// When a batch last asked for it.
    used: Cell<Instant>,
}

/// The open writers.
#[derive(Debug)]
pub struct Writers {
    links: BrokerLinks,
    producing: Producing,
    open: RefCell<BTreeMap<String, Open>>,
    /// The turn to open a writer, so a topic gets one.
    opening: Mutex<()>,
    decoded: Arc<Semaphore>,
}

/// One partition's admitted batch. The outcome of its records is the
/// brokers' business from here on, whether anyone waits for it or not.
#[derive(Debug)]
pub struct Admitted {
    /// Keeps the writer open while its confirmations are awaited.
    writer: Shared,
    records: Vec<SharedTopicPendingRecord>,
    _charged: OwnedSemaphorePermit,
}

impl Admitted {
    /// Wait until every record is confirmed. Gives the first record's
    /// offset.
    pub async fn confirmed(&self) -> Result<i64, WriterError> {
        let mut base = None;
        for record in &self.records {
            let receipt = record.confirmed().await?;
            base.get_or_insert(receipt.record.offset);
        }
        Ok(base.map_or(sentinel::NO_OFFSET, |offset| {
            i64::try_from(offset).unwrap_or(i64::MAX)
        }))
    }
}

impl Writers {
    /// No writer is open until a producer names a topic.
    pub fn new(links: BrokerLinks, producing: Producing) -> Self {
        Self {
            links,
            decoded: Arc::new(Semaphore::new(producing.decoded_budget())),
            producing,
            open: RefCell::new(BTreeMap::new()),
            opening: Mutex::new(()),
        }
    }

    /// When a request that asks to wait `timeout_ms` gives up.
    pub fn deadline(&self, timeout_ms: i32) -> Instant {
        let asked = Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(0));
        Instant::now() + asked.min(self.producing.wait)
    }

    /// Admit `batch` to the partition `led` of topic `name`, in order. A
    /// batch with a record the topic's writer cannot take admits nothing.
    /// The error is the partition's Kafka code.
    pub async fn admit(
        &self,
        name: &str,
        led: Led,
        batch: &Batch<'_>,
        deadline: Instant,
    ) -> Result<Admitted, i16> {
        let (limit, producing) = (self.producing.batch_bytes, &self.producing);
        let count = batch.count().map_err(Invalid::code)?;
        if count == 0 {
            return Err(error::INVALID_RECORD);
        }
        if count > producing.batch_records {
            return Err(Invalid::TooLarge.code());
        }
        let most = Producing::charge(count, batch.decoded_bound(limit));
        let most = u32::try_from(most).map_err(|_| Invalid::TooLarge.code())?;
        let charge = Arc::clone(&self.decoded).acquire_many_owned(most);
        let charge = tokio::time::timeout_at(deadline, charge).await;
        let mut charged = (charge.ok().and_then(Result::ok)).ok_or(error::REQUEST_TIMED_OUT)?;
        let (inputs, decoded) = self.inputs(batch)?;
        // Return what decoding did not take.
        let taken = Producing::charge(count, decoded);
        if let Some(taken) = charged.split(taken) {
            charged = taken;
        }
        let writer = self.writer(name, led, deadline).await?;
        let mut records = Vec::with_capacity(inputs.len());
        {
            let turn = tokio::time::timeout_at(deadline, writer.lock());
            let mut turn = turn.await.map_err(|_| error::REQUEST_TIMED_OUT)?;
            for input in inputs {
                // A full writer holds the turn: its topic takes no more
                // until brokers confirm.
                let sent = turn.send_to_partition(input, led.number);
                match tokio::time::timeout_at(deadline, sent).await {
                    Ok(Ok(record)) => records.push(record),
                    Ok(Err(failure)) => {
                        drop(turn);
                        return Err(self.failed(name, &writer, &failure));
                    }
                    Err(_) => return Err(error::REQUEST_TIMED_OUT),
                }
            }
        }
        Ok(Admitted {
            writer,
            records,
            _charged: charged,
        })
    }

    /// The writer inputs of `batch`'s records, and the bytes they took
    /// decoded.
    fn inputs(&self, batch: &Batch<'_>) -> Result<(Vec<RecordInput>, usize), i16> {
        let (limit, limits) = (self.producing.batch_bytes, self.producing.writer.limits);
        let mut decoded = Vec::new();
        let records = batch.records(&mut decoded, limit);
        let records = records.map_err(Invalid::code)?;
        let mut inputs = Vec::with_capacity(records.len());
        for (index, kept) in records.iter().enumerate() {
            let parts = record::parts(kept);
            let bytes: usize = parts.iter().map(Bytes::len).sum();
            if bytes > limits.max_record_bytes || parts.len() > limits.max_parts {
                return Err(error::MESSAGE_TOO_LARGE);
            }
            // A retried batch of an idempotent producer repeats its IDs.
            let id = batch.producer.map_or_else(MessageId::new, |producer| {
                record::message_id(producer, index)
            });
            inputs.push(RecordInput::multipart(id, parts));
        }
        let taken = match batch.codec {
            Codec::None => batch.sent_bytes(),
            Codec::Gzip | Codec::Snappy | Codec::Lz4 | Codec::Zstd => decoded.len(),
        };
        Ok((inputs, taken))
    }

    /// Close the writer `admitted` used, after it failed. The next batch
    /// for its topic opens another.
    pub fn close(&self, name: &str, admitted: &Admitted, failure: &WriterError) {
        eprintln!("ozzy-kafka: topic {name}: writer failed: {failure}");
        self.forget(name, &admitted.writer);
    }

    /// Close the writer of topic `name`, which was deleted.
    pub fn forget_topic(&self, name: &str) {
        self.open.borrow_mut().remove(name);
    }

    fn forget(&self, name: &str, writer: &Shared) {
        let mut open = self.open.borrow_mut();
        if open
            .get(name)
            .is_some_and(|kept| Rc::ptr_eq(&kept.writer, writer))
        {
            open.remove(name);
        }
    }

    /// The Kafka code of a failed send, after closing a writer that
    /// cannot go on.
    fn failed(&self, name: &str, writer: &Shared, failure: &TopicWriterError) -> i16 {
        match failure {
            // The topic just got it, and the writer is not through with
            // opening it.
            TopicWriterError::UnknownPartition { .. } => error::LEADER_NOT_AVAILABLE,
            TopicWriterError::Writer(WriterError::RecordLimits)
            | TopicWriterError::Send {
                source: WriterError::RecordLimits,
                ..
            } => error::MESSAGE_TOO_LARGE,
            _ => {
                eprintln!("ozzy-kafka: topic {name}: writer failed: {failure}");
                self.forget(name, writer);
                error::REQUEST_TIMED_OUT
            }
        }
    }

    /// The writer of the topic of partition `led`, which has this `name`, if
    /// it is open. One of a topic that had the name before is closed: another
    /// gateway deleted that.
    fn opened(&self, name: &str, led: Led) -> Option<Shared> {
        let mut open = self.open.borrow_mut();
        let kept = open.get(name)?;
        if kept.topic != led.topic {
            open.remove(name);
            return None;
        }
        kept.used.set(Instant::now());
        kept.partitions.set(led.partitions);
        Some(kept.writer.clone())
    }

    /// The writer of the topic of partition `led`, which has this `name`,
    /// opened on first use.
    async fn writer(&self, name: &str, led: Led, deadline: Instant) -> Result<Shared, i16> {
        if let Some(writer) = self.opened(name, led) {
            return Ok(writer);
        }
        let turn = tokio::time::timeout_at(deadline, self.opening.lock());
        let _turn = turn.await.map_err(|_| error::REQUEST_TIMED_OUT)?;
        if let Some(writer) = self.opened(name, led) {
            return Ok(writer);
        }
        self.make_room(led.partitions).await?;
        let (config, retry) = (self.producing.writer.clone(), self.producing.retry);
        let opened = SharedTopicWriter::open(&self.links, name, config, retry);
        let opened = tokio::time::timeout_at(deadline, opened).await;
        let writer = match opened.map_err(|_| error::REQUEST_TIMED_OUT)? {
            // A broker that has not heard yet which topic has the name now.
            Ok(writer) if writer.metadata().id() != led.topic => {
                return Err(error::LEADER_NOT_AVAILABLE);
            }
            Ok(writer) => Rc::new(Mutex::new(writer)),
            Err(failure) => {
                // Nothing was admitted, so the producer may send again.
                let code = match &failure {
                    TopicWriterError::Broker(failure) => routes::code(failure),
                    _ => error::LEADER_NOT_AVAILABLE,
                };
                if code == error::LEADER_NOT_AVAILABLE {
                    eprintln!("ozzy-kafka: topic {name}: no writer: {failure}");
                }
                return Err(code);
            }
        };
        let opened = Open {
            writer: writer.clone(),
            topic: led.topic,
            partitions: Cell::new(led.partitions),
            used: Cell::new(Instant::now()),
        };
        self.open.borrow_mut().insert(name.to_owned(), opened);
        Ok(writer)
    }

    /// Make room for the writer of a topic with this many `partitions`:
    /// close those no request uses, the one unused the longest first. A topic
    /// deleted through another gateway leaves its writer behind.
    async fn make_room(&self, partitions: usize) -> Result<(), i16> {
        while let Some(idle) = self.excess(partitions)? {
            // Its room is back once it closed. It has nothing to confirm to
            // anyone, so how that ends does not matter.
            if let Some(writer) = Rc::into_inner(idle.writer) {
                let closed = writer.into_inner().close();
                let _ = tokio::time::timeout(CLOSING, closed).await;
            }
        }
        Ok(())
    }

    /// Take a writer to close before one for `partitions` more fits, if any.
    fn excess(&self, partitions: usize) -> Result<Option<Open>, i16> {
        let mut open = self.open.borrow_mut();
        let held: usize = open.values().map(|kept| kept.partitions.get()).sum();
        if open.is_empty() || held + partitions <= self.producing.partitions {
            return Ok(None);
        }
        let idle = open
            .iter()
            .filter(|(_, kept)| Rc::strong_count(&kept.writer) == 1)
            .min_by_key(|(_, kept)| kept.used.get());
        let name = idle.map(|(name, _)| name.clone());
        let name = name.ok_or(error::LEADER_NOT_AVAILABLE)?;
        Ok(open.remove(&name))
    }
}
