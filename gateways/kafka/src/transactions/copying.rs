//! Brings what a transaction staged to the topics it is for.
//!
//! What a small transaction staged is still at hand. For a larger one, the
//! transactions topic is read again from its first record to its end. Each
//! partition gets its records once and in the order its producer gave them,
//! with message IDs that depend on nothing else. So whoever has to go on with a
//! transaction finds what is there already by these IDs.

use super::order::{Order, Span, distance};
use super::producer::{By, Ended, Partitions};
use super::record::{self, Said};
use crate::api::error;
use crate::batch::Producer;
use crate::groups::record::{Key, Mark, MarkKey, Value, encode};
use crate::leading::wall;
use crate::record::{message_id, sequence};
use crate::routes::Routes;
use crate::writers::{Admitted, Led, Producing, Writers};
use crate::{groups, transactions};
use bytes::Bytes;
use ozzy::{
    BrokerLinks, MessageId, Offset, ReaderStart, RecordInput, TopicCheckpoint, TopicReader,
    TopicReaderConfig, TopicReaderError, TopicRecord,
};
use ozzy_proto::reader::IdPolicy;
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;
use tokio::time::Instant;

/// Records and bytes read before they are written.
const CHUNK: (usize, usize) = (512, 1 << 20);

/// Bytes written before the oldest have to be confirmed.
const UNCONFIRMED: usize = 4 << 20;

/// Records of a partition held because one before them is missing. It is taken
/// for lost beyond them.
const EARLY: usize = 8192;

/// Topics whose routes stay cached.
const CACHED: usize = 1024;

/// One partition that a transaction wrote to.
struct Target {
    /// `None` if its topic is gone.
    led: Option<Led>,
    /// The sequence of the first record.
    first: i32,
    /// Records of it that are there already.
    copied: u32,
    order: Order<Carried>,
    /// Records to write next.
    ready: Vec<Carried>,
}

/// One record on its way to its topic.
struct Carried {
    sequence: i32,
    bytes: usize,
    record: RecordInput,
}

impl Target {
    /// Give what `order` lets go, unless it is there already.
    fn let_go(&mut self, order: impl FnOnce(&mut Order<Carried>, &mut dyn FnMut(Carried))) {
        let (first, copied, ready) = (self.first, self.copied, &mut self.ready);
        order(&mut self.order, &mut |copy: Carried| {
            if distance(first, copy.sequence).is_some_and(|place| place >= copied) {
                ready.push(copy);
            }
        });
    }
}

/// Writes what transactions staged.
#[derive(Debug)]
pub(super) struct Copier {
    links: BrokerLinks,
    routes: Routes,
    writers: Writers,
    /// How long each step may take.
    wait: Duration,
}

/// What was written and is not confirmed yet: the topic, the bytes, and the
/// records.
type Written = VecDeque<(String, usize, Admitted)>;

impl Copier {
    /// Writes as `producing` says.
    pub(super) fn new(links: BrokerLinks, producing: Producing) -> Self {
        Self {
            routes: Routes::new(links.clone(), CACHED),
            wait: producing.wait,
            writers: Writers::new(links.clone(), producing),
            links,
        }
    }

    fn deadline(&self) -> Instant {
        Instant::now() + self.wait
    }

    /// Bring `ended`, of partition `number` of the transactions topic, to its
    /// topics and groups, as long as this gateway is `serving` it. Gives whether
    /// it was committed in the end.
    pub(super) async fn conclude(
        &self,
        number: u32,
        ended: &Ended,
        serving: &impl Fn() -> bool,
    ) -> Result<bool, String> {
        let mut committed = ended.commit;
        if committed && !ended.transaction.spans.is_empty() {
            committed = self.copy(number, ended, serving).await?;
        }
        if serving() {
            self.mark(ended, committed).await?;
        }
        Ok(committed)
    }

    /// Write what `ended` staged. `false` if the transactions topic no longer
    /// has all of it.
    async fn copy(
        &self,
        number: u32,
        ended: &Ended,
        serving: &impl Fn() -> bool,
    ) -> Result<bool, String> {
        let mut targets = self.targets(ended).await?;
        let mut written = Written::new();
        if let Some(held) = &ended.held {
            for parts in held.records() {
                take(parts, ended, &mut targets);
            }
            finish(ended, &mut targets);
            self.write(&mut targets, &mut written, serving).await?;
            self.confirm(&mut written, 0).await?;
            return Ok(true);
        }
        let mut reader = match self.staged(number, ended).await {
            Err(TopicReaderError::RetentionGap { .. }) => return Ok(lost(ended)),
            opened => opened.map_err(|failure| failure.to_string())?,
        };
        let mut done = false;
        while !done {
            let chunk = tokio::time::timeout_at(self.deadline(), chunk(&mut reader)).await;
            let chunk = match chunk.map_err(|_| "no records to read".to_owned())? {
                Err(TopicReaderError::RetentionGap { .. }) => return Ok(lost(ended)),
                chunk => chunk.map_err(|failure| failure.to_string())?,
            };
            for read in &chunk {
                done |= read.offset.get() >= ended.end;
                if !done {
                    take(read.payload.as_slice(), ended, &mut targets);
                }
            }
            if done {
                finish(ended, &mut targets);
            }
            self.write(&mut targets, &mut written, serving).await?;
            let most = if done { 0 } else { UNCONFIRMED };
            self.confirm(&mut written, most).await?;
        }
        Ok(true)
    }

    /// Where the records of `ended` go.
    async fn targets(&self, ended: &Ended) -> Result<Partitions<Target>, String> {
        let mut targets = Partitions::new();
        for (topic, spans) in &ended.transaction.spans {
            let mut partitions = BTreeMap::new();
            for (&partition, &span) in spans {
                let deadline = self.deadline();
                let led = match self.routes.partition(topic, partition, deadline).await {
                    Ok((routes, number)) => Some(Led {
                        topic: routes.metadata().id(),
                        number,
                        partitions: routes.metadata().partition_count(),
                    }),
                    Err(error::UNKNOWN_TOPIC_OR_PARTITION) => {
                        eprintln!(
                            "ozzy-kafka: transactional ID {}: topic {topic} is gone: what its \
                             transaction wrote there is dropped",
                            ended.id
                        );
                        None
                    }
                    Err(code) => return Err(format!("topic {topic}: error {code}")),
                };
                let copied = match led {
                    Some(led) if ended.resumed => {
                        let copied = self.copied(topic, led, ended.transaction.by, span);
                        copied.await.map_err(|failure| failure.to_string())?
                    }
                    _ => 0,
                };
                let target = Target {
                    led,
                    first: span.first,
                    copied,
                    order: Order::new(span),
                    ready: Vec::new(),
                };
                partitions.insert(partition, target);
            }
            targets.insert(topic.clone(), partitions);
        }
        Ok(targets)
    }

    /// How many records of `span`, by the producer `by`, the partition `led` of
    /// `topic` has. They were written in order, so the last one tells.
    async fn copied(
        &self,
        topic: &str,
        led: Led,
        by: By,
        span: Span,
    ) -> Result<u32, TopicReaderError> {
        let config = TopicReaderConfig {
            start: ReaderStart::RecordId {
                partition: led.number,
                id: message_id(of(by, span.first), 0),
                policy: IdPolicy::FirstRetained,
            },
            ..TopicReaderConfig::default()
        };
        let mut reader = TopicReader::open(self.links.clone(), topic, config).await?;
        match reader.subscribed().await {
            Err(TopicReaderError::RecordNotFound { .. }) => return Ok(0),
            subscribed => subscribed?,
        }
        let Some(position) = reader.position(led.number) else {
            return Ok(0);
        };
        let (mut next, mut copied) = (position.start.get(), 0);
        while next < position.end.get() {
            let read = reader.next().await?;
            next = read.offset.get().saturating_add(1);
            let place = sequence(read.message_id, by.producer, by.epoch)
                .and_then(|sequence| distance(span.first, sequence));
            copied = copied.max(place.map_or(0, |place| place + 1));
        }
        Ok(copied)
    }

    /// A reader of partition `number` of the transactions topic from the first
    /// record of `ended`.
    async fn staged(&self, number: u32, ended: &Ended) -> Result<TopicReader, TopicReaderError> {
        let topic = self.links.topic(transactions::NAME).await?.id();
        let start = Offset::new(ended.transaction.start.offset);
        let config = TopicReaderConfig {
            start: ReaderStart::Checkpoint(TopicCheckpoint {
                topic,
                positions: vec![(number, start)],
            }),
            partitions: Some(vec![number]),
            ..TopicReaderConfig::default()
        };
        TopicReader::open(self.links.clone(), transactions::NAME, config).await
    }

    /// Write the records that are ready, if this gateway is still `serving` the
    /// transaction.
    async fn write(
        &self,
        targets: &mut Partitions<Target>,
        written: &mut Written,
        serving: &impl Fn() -> bool,
    ) -> Result<(), String> {
        if !serving() {
            return Err("another gateway goes on with it".to_owned());
        }
        for (topic, partitions) in targets {
            for target in partitions.values_mut() {
                let ready = std::mem::take(&mut target.ready);
                let Some(led) = target.led.filter(|_| !ready.is_empty()) else {
                    continue;
                };
                let bytes = ready.iter().map(|copy| copy.bytes).sum();
                let records = ready.into_iter().map(|copy| copy.record).collect();
                let admitted = self.append(topic, led, records).await?;
                written.push_back((topic.clone(), bytes, admitted));
            }
        }
        Ok(())
    }

    async fn append(
        &self,
        topic: &str,
        led: Led,
        records: Vec<RecordInput>,
    ) -> Result<Admitted, String> {
        let admitted = self.writers.append(topic, led, records, self.deadline());
        admitted.await.map_err(|code| {
            // Another topic may have the name by now.
            self.routes.evict(topic);
            format!("topic {topic}: not written: error {code}")
        })
    }

    /// Wait until at most `most` bytes of `written` are not confirmed.
    async fn confirm(&self, written: &mut Written, most: usize) -> Result<(), String> {
        let mut unconfirmed: usize = written.iter().map(|(_, bytes, _)| bytes).sum();
        while unconfirmed > most
            && let Some((topic, bytes, admitted)) = written.pop_front()
        {
            unconfirmed -= bytes;
            let confirmed = tokio::time::timeout_at(self.deadline(), admitted.confirmed()).await;
            match confirmed {
                Ok(Ok(_)) => {}
                Ok(Err(failure)) => {
                    self.writers.close(&topic, &admitted, &failure);
                    return Err(format!("topic {topic}: {failure}"));
                }
                Err(_) => return Err(format!("topic {topic}: not confirmed in time")),
            }
        }
        Ok(())
    }

    /// Tell the groups of `ended` what became of the offsets it commits.
    async fn mark(&self, ended: &Ended, committed: bool) -> Result<(), String> {
        let mut written = Written::new();
        for group in &ended.transaction.groups {
            let deadline = self.deadline();
            let led = self.routes.coordinator(groups::NAME, group, deadline);
            let led = led
                .await
                .map_err(|code| format!("group {group}: error {code}"))?;
            let key = Key::Mark(MarkKey {
                group: group.clone(),
                producer: ended.transaction.by.producer,
            });
            let mark = Value::Mark(Mark {
                number: ended.number,
                epoch: ended.epoch,
                committed,
                time: wall(),
            });
            let parts = encode(&key, Some(&mark), usize::MAX);
            let record = RecordInput::multipart(MessageId::new(), parts);
            let admitted = self.append(groups::NAME, led, vec![record]).await?;
            written.push_back((groups::NAME.to_owned(), 1, admitted));
        }
        self.confirm(&mut written, 0).await
    }
}

/// The producer `by` at `sequence`.
const fn of(by: By, sequence: i32) -> Producer {
    Producer {
        id: by.producer,
        epoch: by.epoch,
        sequence,
    }
}

/// Say that the transactions topic no longer has all of `ended`. Nothing more
/// of it is written, and its groups keep the offsets they had.
fn lost(ended: &Ended) -> bool {
    eprintln!(
        "ozzy-kafka: transactional ID {}: topic {} deleted records of a transaction before they \
         were written to their topics; it is aborted",
        ended.id,
        transactions::NAME
    );
    false
}

/// The next records of `reader`, at least one and those ready behind it.
async fn chunk(reader: &mut TopicReader) -> Result<Vec<TopicRecord>, TopicReaderError> {
    let (records, bytes) = CHUNK;
    let mut chunk = vec![reader.next().await?];
    let mut taken = 0;
    while chunk.len() < records
        && taken < bytes
        && let Some(record) = reader.try_next()?
    {
        taken += record
            .payload
            .as_slice()
            .iter()
            .map(Bytes::len)
            .sum::<usize>();
        chunk.push(record);
    }
    Ok(chunk)
}

/// Take the record with these `parts` for its partition, if it is of `ended`.
fn take(parts: &[Bytes], ended: &Ended, targets: &mut Partitions<Target>) {
    let Ok(Some(Said::Staged(staged))) = record::read(parts) else {
        return;
    };
    let (producer, by) = (staged.producer, ended.transaction.by);
    if staged.id != ended.id || (producer.id, producer.epoch) != (by.producer, by.epoch) {
        return;
    }
    let target = (targets.get_mut(staged.topic))
        .and_then(|partitions| partitions.get_mut(&staged.partition));
    let Some(target) = target else {
        return;
    };
    let parts = parts.iter().skip(1);
    let copy = Carried {
        sequence: producer.sequence,
        bytes: parts.clone().map(Bytes::len).sum(),
        record: RecordInput::multipart(message_id(producer, 0), parts.cloned()),
    };
    target.let_go(|order, ready| order.take(producer.sequence, copy, ready));
    if target.order.waiting() > EARLY {
        target.let_go(|order, ready| order.skip(ready));
    }
}

/// Let what waits go: nothing more comes.
fn finish(ended: &Ended, targets: &mut Partitions<Target>) {
    for (topic, partitions) in targets {
        for (partition, target) in partitions {
            if !target.order.whole() {
                eprintln!(
                    "ozzy-kafka: transactional ID {}: topic {topic} partition {partition}: its \
                     producer left out sequences",
                    ended.id
                );
            }
            while target.order.waiting() > 0 {
                target.let_go(|order, ready| order.skip(ready));
            }
        }
    }
}
