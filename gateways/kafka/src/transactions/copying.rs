//! Brings what a transaction staged to the topics it is for.
//!
//! What a small transaction staged is still at hand. For a larger one, the
//! transactions topic is read again from its first record to its end. Each
//! partition gets its records once and in their order, with message IDs that
//! depend on nothing else. So whoever has to go on with a transaction finds what
//! is there already by these IDs.

use super::order::{Span, after, distance};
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
use std::pin::pin;
use std::time::Duration;
use tokio::time::Instant;

/// Records and bytes read before they are written.
const CHUNK: (usize, usize) = (512, 1 << 20);

/// Bytes written before the oldest have to be confirmed.
const UNCONFIRMED: usize = 4 << 20;

/// Topics whose routes stay cached.
const CACHED: usize = 1024;

/// How often a partition that its topic does not have is looked for, a second
/// apart: a broker may not know yet that the topic grew.
const LOOKUPS: u32 = 30;

/// How often a step that may take long looks whether it is still wanted.
const LOOK: Duration = Duration::from_secs(1);

/// Why nothing more is done for a transaction.
const SERVED: &str = "another gateway goes on with it";

/// One partition that a transaction wrote to.
struct Target {
    /// `None` if its topic is gone.
    led: Option<Led>,
    /// The sequence of the record that comes next.
    next: i32,
    /// The one after its last.
    end: i32,
    /// Records that are there already.
    copied: u32,
    /// Records to write next, and their bytes.
    ready: Vec<RecordInput>,
    bytes: usize,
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
        let spans = &ended.transaction.spans;
        let concluded = async {
            let mut committed = ended.commit;
            if committed && !spans.is_empty() {
                committed = self.copy(number, ended, serving).await?;
            }
            self.mark(ended, committed, serving).await?;
            Ok(committed)
        };
        concluded.await.inspect_err(|_| {
            // Other topics may have the names by now, or none.
            for topic in spans.keys().map(String::as_str).chain([groups::NAME]) {
                self.routes.evict(topic);
            }
        })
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
            self.write(&mut targets, &mut written, serving).await?;
            self.confirm(&mut written, 0, serving).await?;
            return Ok(whole(&targets) || lost(ended));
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
            self.write(&mut targets, &mut written, serving).await?;
            let most = if done { 0 } else { UNCONFIRMED };
            self.confirm(&mut written, most, serving).await?;
        }
        Ok(whole(&targets) || lost(ended))
    }

    /// Where the records of `ended` go.
    async fn targets(&self, ended: &Ended) -> Result<Partitions<Target>, String> {
        let mut targets = Partitions::new();
        for (topic, spans) in &ended.transaction.spans {
            let mut partitions = BTreeMap::new();
            for (&partition, &span) in spans {
                let led = self.led(topic, partition, ended).await?;
                let copied = match led {
                    Some(led) if ended.tries > 0 => {
                        let copied = self.copied(topic, led, ended.transaction.by, span);
                        let copied = tokio::time::timeout_at(self.deadline(), copied).await;
                        let copied = copied.map_err(|_| "not read in time".to_owned());
                        copied.and_then(|read| read.map_err(|e| e.to_string()))?
                    }
                    _ => 0,
                };
                let target = Target {
                    led,
                    next: span.first,
                    end: span.end,
                    copied,
                    ready: Vec::new(),
                    bytes: 0,
                };
                partitions.insert(partition, target);
            }
            targets.insert(topic.clone(), partitions);
        }
        Ok(targets)
    }

    /// Partition `index` of `topic`, or `None` if the topic is gone: what
    /// `ended` wrote there is dropped then.
    async fn led(&self, topic: &str, index: i32, ended: &Ended) -> Result<Option<Led>, String> {
        let found = self.routes.partition(topic, index, self.deadline()).await;
        let code = match found {
            Ok((routes, number)) => {
                return Ok(Some(Led {
                    topic: routes.metadata().id(),
                    number,
                    partitions: routes.metadata().partition_count(),
                }));
            }
            Err(code) => code,
        };
        if code != error::UNKNOWN_TOPIC_OR_PARTITION {
            return Err(format!("topic {topic}: error {code}"));
        }
        let named = self.routes.get_by(topic, self.deadline()).await;
        if named.err() != Some(error::UNKNOWN_TOPIC_OR_PARTITION) && ended.tries < LOOKUPS {
            return Err(format!("topic {topic} has no partition {index} yet"));
        }
        eprintln!(
            "ozzy-kafka: transactional ID {}: topic {topic} is gone, or its partition {index}: \
             what its transaction wrote there is dropped",
            ended.id
        );
        Ok(None)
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
        for (topic, partitions) in targets {
            for target in partitions.values_mut() {
                let records = std::mem::take(&mut target.ready);
                let bytes = std::mem::take(&mut target.bytes);
                let Some(led) = target.led.filter(|_| !records.is_empty()) else {
                    continue;
                };
                let admitted = self.append(topic, led, records, serving).await?;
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
        serving: &impl Fn() -> bool,
    ) -> Result<Admitted, String> {
        let never = Instant::now() + Duration::from_hours(24 * 365);
        let admitted = self.writers.append(topic, led, records, never);
        let admitted = patiently(admitted, serving).await?;
        admitted.map_err(|code| format!("topic {topic}: not written: error {code}"))
    }

    /// Wait until at most `most` bytes of `written` are not confirmed.
    async fn confirm(
        &self,
        written: &mut Written,
        most: usize,
        serving: &impl Fn() -> bool,
    ) -> Result<(), String> {
        let mut unconfirmed: usize = written.iter().map(|(_, bytes, _)| bytes).sum();
        while unconfirmed > most
            && let Some((topic, bytes, admitted)) = written.pop_front()
        {
            unconfirmed -= bytes;
            let confirmed = patiently(admitted.confirmed(), serving).await?;
            confirmed.map_err(|failure| {
                self.writers.close(&topic, &admitted, &failure);
                format!("topic {topic}: {failure}")
            })?;
        }
        Ok(())
    }

    /// Tell the groups of `ended` what became of the offsets it commits.
    async fn mark(
        &self,
        ended: &Ended,
        committed: bool,
        serving: &impl Fn() -> bool,
    ) -> Result<(), String> {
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
            let admitted = self.append(groups::NAME, led, vec![record], serving);
            let admitted = admitted.await?;
            written.push_back((groups::NAME.to_owned(), 1, admitted));
        }
        self.confirm(&mut written, 0, serving).await
    }
}

/// What `work` gives, unless this gateway stops `serving` the transaction. It has
/// no other limit: what was given up could still be written, and then once more.
async fn patiently<T>(
    work: impl Future<Output = T>,
    serving: &impl Fn() -> bool,
) -> Result<T, String> {
    let mut work = pin!(work);
    while serving() {
        if let Ok(done) = tokio::time::timeout(LOOK, &mut work).await {
            return Ok(done);
        }
    }
    Err(SERVED.to_owned())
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
    // A batch that came again has sequences that were taken.
    if producer.sequence != target.next {
        return;
    }
    target.next = after(target.next, 1);
    if target.copied > 0 {
        target.copied -= 1;
        return;
    }
    let parts = parts.iter().skip(1);
    target.bytes += parts.clone().map(Bytes::len).sum::<usize>();
    let record = RecordInput::multipart(message_id(producer, 0), parts.cloned());
    target.ready.push(record);
}

/// Whether every record of each partition was taken.
fn whole(targets: &Partitions<Target>) -> bool {
    let mut partitions = targets.values().flat_map(BTreeMap::values);
    partitions.all(|target| target.next == target.end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn slow_work_is_waited_for_until_another_gateway_goes_on_with_it() {
        let hour = Duration::from_hours(1);
        let done = patiently(tokio::time::sleep(hour), &|| true).await;
        assert_eq!(done, Ok(()));
        let from = Instant::now();
        let served = || from.elapsed() < Duration::from_mins(5);
        let stopped = patiently(tokio::time::sleep(hour), &served).await;
        assert_eq!(stopped, Err(SERVED.to_owned()));
        assert!(from.elapsed() < Duration::from_mins(5) + 2 * LOOK);
    }
}
