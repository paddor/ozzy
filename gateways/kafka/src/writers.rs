//! The gateway's Ozzy producers: one topic writer per Kafka topic, shared
//! by every connection of the gateway's thread.
//!
//! Connections take turns admitting a batch, so the records of one batch
//! stay together. They wait for confirmation outside their turn.
//!
//! A batch's decoded records count against the gateway's decoded bytes
//! from before they are decoded until they are confirmed.

use crate::api::{error, sentinel};
use crate::batch::{Batch, Codec, Invalid, Producer, Record};
use crate::sequences::Numbered;
use crate::transactions::{self, order::after, record::Staged};
use crate::{record, routes};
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

/// One topic's writer.
#[derive(Debug)]
struct Shared {
    /// The writer, and the turn to admit to it.
    turn: Mutex<SharedTopicWriter>,
    /// No other one of the gateway's thread has it.
    number: u64,
}

/// How long a writer that no request uses may take to close.
const CLOSING: Duration = Duration::from_secs(1);

/// A partition to write to. What Kafka clients produce, only the gateway beside
/// its leader takes.
#[derive(Debug, Clone, Copy)]
pub struct Led {
    /// The topic that has the name now.
    pub topic: TopicId,
    /// Its number in its topic.
    pub number: u32,
    /// How many partitions its topic has.
    pub partitions: usize,
}

/// Where a batch goes.
#[derive(Debug, Clone, Copy)]
pub enum Target<'a> {
    /// To this partition of the topic with this name.
    Topic(&'a str, Led),
    /// To the transactions topic, until its transaction is over.
    Staged(Staging<'a>),
}

/// Where a transaction's batch waits, and for what.
#[derive(Debug, Clone, Copy)]
pub struct Staging<'a> {
    /// The partition of the transactions topic.
    pub led: Led,
    /// The transactional ID.
    pub id: &'a str,
    /// The topic the batch is for.
    pub topic: &'a str,
    /// The partition it is for.
    pub partition: i32,
}

impl Staging<'_> {
    /// What stands before record `index` of `batch`.
    fn header(&self, batch: &Batch<'_>, index: usize) -> Result<Bytes, i16> {
        // Only an idempotent producer has transactions.
        let producer = batch.producer.ok_or(error::INVALID_RECORD)?;
        Ok(transactions::record::staged(&Staged {
            id: self.id,
            producer: Producer {
                sequence: after(producer.sequence, index),
                ..producer
            },
            topic: self.topic,
            partition: self.partition,
        }))
    }
}

/// The writer of one topic.
#[derive(Debug)]
struct Open {
    writer: Rc<Shared>,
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
    /// The turn to open a writer, so a topic gets one, and how many were.
    opening: Mutex<u64>,
    /// Room for [`Producing::decoded_bytes`].
    decoded: Arc<Semaphore>,
}

/// One partition's admitted batch. The outcome of its records is the
/// brokers' business from here on, whether anyone waits for it or not.
#[derive(Debug)]
pub struct Admitted {
    /// Keeps the writer open while its confirmations are awaited.
    writer: Rc<Shared>,
    /// Whether the records wait in the transactions topic. What offsets they
    /// have there is nobody's business.
    staged: bool,
    records: Vec<SharedTopicPendingRecord>,
    /// The batch, if its producer is idempotent.
    numbered: Option<Numbered>,
    _charged: Option<OwnedSemaphorePermit>,
}

impl Admitted {
    /// Wait until every record is confirmed. Gives the first record's
    /// offset, or -1 for one of a transaction.
    pub async fn confirmed(&self) -> Result<i64, WriterError> {
        let mut base = None;
        for record in &self.records {
            let receipt = record.confirmed().await;
            let receipt = receipt.inspect_err(|_| self.each_numbered(Numbered::refused))?;
            base.get_or_insert(receipt.record.offset);
        }
        self.each_numbered(Numbered::confirmed);
        let base = base.filter(|_| !self.staged);
        Ok(base.map_or(sentinel::NO_OFFSET, |offset| {
            i64::try_from(offset).unwrap_or(i64::MAX)
        }))
    }

    /// This is the batch `numbered`, if its producer is idempotent.
    #[must_use]
    pub fn of(self, numbered: Option<Numbered>) -> Self {
        if let Some(numbered) = &numbered {
            numbered.taken(self.writer.number);
        }
        Self { numbered, ..self }
    }

    /// Stop waiting for it. The records stay with the writer, and their outcome
    /// is unknown.
    pub fn leave(&self) {
        self.each_numbered(Numbered::unheard);
    }

    fn each_numbered(&self, tell: impl Fn(&Numbered)) {
        self.numbered.iter().for_each(tell);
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
            opening: Mutex::new(0),
        }
    }

    /// When a request that asks to wait `timeout_ms` gives up.
    pub fn deadline(&self, timeout_ms: i32) -> Instant {
        let asked = Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(0));
        Instant::now() + asked.min(self.producing.wait)
    }

    /// Admit `batch` where `to` says, in order. One of an idempotent producer,
    /// `numbered`, is refused unless it follows those before it. A batch with a
    /// record the topic's writer cannot take admits nothing. The error is the
    /// partition's Kafka code.
    pub async fn admit(
        &self,
        to: Target<'_>,
        batch: &Batch<'_>,
        numbered: Option<&Numbered>,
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
        let (inputs, decoded) = self.inputs(batch, &to)?;
        // Return what decoding did not take.
        let taken = Producing::charge(count, decoded);
        if let Some(taken) = charged.split(taken) {
            charged = taken;
        }
        let (name, led) = match &to {
            Target::Topic(name, led) => (*name, *led),
            Target::Staged(staging) => (transactions::NAME, staging.led),
        };
        let writer = self.writer(name, led, deadline).await?;
        if numbered.is_some_and(|numbered| !numbered.follows(writer.number)) {
            // Its producer sends it again, behind the others.
            return Err(error::LEADER_NOT_AVAILABLE);
        }
        let admitted = self.send((name, led.number), writer, inputs, deadline);
        let admitted = admitted.await?;
        Ok(Admitted {
            _charged: Some(charged),
            ..admitted
        })
    }

    /// Admit `inputs` to the partition `led` of topic `name`, in order and
    /// without others between them. The error is the partition's Kafka code.
    pub async fn append(
        &self,
        name: &str,
        led: Led,
        inputs: Vec<RecordInput>,
        deadline: Instant,
    ) -> Result<Admitted, i16> {
        let writer = self.writer(name, led, deadline).await?;
        self.send((name, led.number), writer, inputs, deadline)
            .await
    }

    /// Admit `inputs` to partition `number` of topic `name` through its `writer`.
    async fn send(
        &self,
        (name, number): (&str, u32),
        writer: Rc<Shared>,
        inputs: Vec<RecordInput>,
        deadline: Instant,
    ) -> Result<Admitted, i16> {
        let mut records = Vec::with_capacity(inputs.len());
        {
            let turn = tokio::time::timeout_at(deadline, writer.turn.lock());
            let mut turn = turn.await.map_err(|_| error::REQUEST_TIMED_OUT)?;
            for input in inputs {
                // A full writer holds the turn: its topic takes no more
                // until brokers confirm.
                let sent = turn.send_to_partition(input, number);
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
            staged: name == transactions::NAME,
            records,
            numbered: None,
            _charged: None,
        })
    }

    /// The writer inputs of `batch`'s records for `to`, and the bytes they took
    /// decoded.
    fn inputs(&self, batch: &Batch<'_>, to: &Target<'_>) -> Result<(Vec<RecordInput>, usize), i16> {
        let (limit, limits) = (self.producing.batch_bytes, self.producing.writer.limits);
        let mut decoded = Vec::new();
        let records = batch.records(&mut decoded, limit);
        let records = records.map_err(Invalid::code)?;
        let mut inputs = Vec::with_capacity(records.len());
        for (index, kept) in records.iter().enumerate() {
            let parts = record::parts(kept);
            let staged = match to {
                Target::Topic(..) => None,
                Target::Staged(staging) => Some(staging.header(batch, index)?),
            };
            let bytes: usize = staged.iter().chain(&parts).map(Bytes::len).sum();
            if bytes > limits.max_record_bytes || parts.len() + 1 > limits.max_parts {
                return Err(error::MESSAGE_TOO_LARGE);
            }
            inputs.push(match (staged, batch.producer) {
                // Its sequence tells one that comes again.
                (Some(staged), _) => {
                    let parts = std::iter::once(staged).chain(parts);
                    RecordInput::multipart(MessageId::new(), parts)
                }
                // A retried batch of an idempotent producer repeats its IDs.
                (None, Some(producer)) => {
                    RecordInput::multipart(record::message_id(producer, index), parts)
                }
                (None, None) => RecordInput::multipart(MessageId::new(), parts),
            });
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
        let name = if admitted.staged {
            transactions::NAME
        } else {
            name
        };
        eprintln!("ozzy-kafka: topic {name}: writer failed: {failure}");
        self.forget(name, &admitted.writer);
    }

    /// Close the writer of topic `name`, which was deleted.
    pub fn forget_topic(&self, name: &str) {
        self.open.borrow_mut().remove(name);
    }

    fn forget(&self, name: &str, writer: &Rc<Shared>) {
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
    fn failed(&self, name: &str, writer: &Rc<Shared>, failure: &TopicWriterError) -> i16 {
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
    fn opened(&self, name: &str, led: Led) -> Option<Rc<Shared>> {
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
    async fn writer(&self, name: &str, led: Led, deadline: Instant) -> Result<Rc<Shared>, i16> {
        if let Some(writer) = self.opened(name, led) {
            return Ok(writer);
        }
        let turn = tokio::time::timeout_at(deadline, self.opening.lock());
        let mut count = turn.await.map_err(|_| error::REQUEST_TIMED_OUT)?;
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
            Ok(writer) => {
                *count += 1;
                Rc::new(Shared {
                    turn: Mutex::new(writer),
                    number: *count,
                })
            }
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
                let closed = writer.turn.into_inner().close();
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
