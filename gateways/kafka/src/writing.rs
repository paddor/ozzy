//! The gateway's writer of one of the gateways' own topics, and its records in
//! flight.
//!
//! Records wait in a queue and go to the writer in runs, oldest first. A
//! run's admission is one future kept across the owner's turns, so a record
//! that waits for room in the writer holds up only the records behind it,
//! never the owner's timers, loads, or confirmations. The writer batches
//! what it admits back to back.
//!
//! A partition confirms its records in the order the writer took them, so
//! one wait on the oldest record of each partition stands for all of them:
//! when it ends, the records behind it that are confirmed by then end too.

use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use ozzy::{BrokerLinks, MessageId, RecordInput, RetryPolicy, SharedTopicWriter};
use ozzy::{SharedTopicPendingRecord, SharedTopicWriterConfig};
use std::collections::{BTreeMap, VecDeque};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::Instant;

/// One record to send to a partition that the gateway serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outgoing {
    /// What its maker is told of it by.
    pub id: u64,
    /// The record's message ID.
    pub message: MessageId,
    /// The record's parts.
    pub parts: Vec<Bytes>,
}

/// How long records may take, and how they are sent.
#[derive(Debug, Clone)]
pub struct Sending {
    /// Bounds and batching of the topic's writer.
    pub writer: SharedTopicWriterConfig,
    /// Timeouts and backoff of that writer.
    pub retry: RetryPolicy,
    /// How long a record may wait to be sent, queue time included, and then
    /// again to be confirmed. Past it, what waits for it fails; the record may
    /// still land.
    pub wait: Duration,
}

/// Records in one run, so the owner gets its turn back.
const ADMITS: usize = 64;

/// A record's outcome.
#[derive(Debug, Clone, Copy)]
pub(super) struct Written {
    /// The partition it is for.
    pub number: u32,
    /// The load of the partition that made it.
    pub load: u64,
    /// Its ID, as its maker gave it.
    pub id: u64,
    /// Its offset, if it was confirmed.
    pub offset: Option<u64>,
}

/// A record not sent yet, for partition `number` and the coordinator of
/// `load`. Past `due` it is answered as not confirmed, unsent.
struct Queued {
    number: u32,
    load: u64,
    outgoing: Outgoing,
    due: Instant,
}

/// A record the writer took. Past `due` unconfirmed, it is answered as not
/// confirmed.
struct Flying {
    number: u32,
    load: u64,
    id: u64,
    due: Instant,
    pending: SharedTopicPendingRecord,
}

/// What a finished run hands back.
struct Run {
    /// The writer, if it still works.
    writer: Option<SharedTopicWriter>,
    /// The records the writer took, in order.
    flying: Vec<Flying>,
    /// The records the writer did not take: not confirmed.
    unsent: Vec<Written>,
    /// The records not tried, once the writer failed: the next run takes
    /// them with another writer.
    rest: VecDeque<Queued>,
}

/// One partition's records in flight.
#[derive(Default)]
struct Partition {
    /// Whether its oldest record is watched.
    watched: bool,
    /// The records behind the oldest, in the order the writer took them.
    behind: VecDeque<Flying>,
}

/// How to open a writer of the topic.
#[derive(Clone)]
struct Opener {
    links: BrokerLinks,
    topic: &'static str,
    config: SharedTopicWriterConfig,
    retry: RetryPolicy,
}

type Admission = Pin<Box<dyn Future<Output = Run>>>;
/// The wait on a partition's oldest record, and its offset if confirmed.
type Watch = Pin<Box<dyn Future<Output = (Flying, Option<u64>)>>>;

/// Sends the coordinators' records and waits for their confirmations.
pub(super) struct Writing {
    opener: Opener,
    /// How long a record may wait to be sent, queue time included, and
    /// then to be confirmed.
    wait: Duration,
    /// Opened at the first record, and again after it fails. The running
    /// admission holds it.
    writer: Option<SharedTopicWriter>,
    /// Records not sent yet, oldest first.
    queue: VecDeque<Queued>,
    /// The admission of the oldest records, kept across turns.
    admitting: Option<Admission>,
    /// The partitions the writer took records for.
    partitions: BTreeMap<u32, Partition>,
    /// One wait for each partition whose oldest record is watched.
    watching: FuturesUnordered<Watch>,
}

impl Writing {
    /// A writer of `topic` through `links`, opened when needed, that sends as
    /// `sending` says.
    pub(super) fn new(links: BrokerLinks, topic: &'static str, sending: &Sending) -> Self {
        let opener = Opener {
            links,
            topic,
            config: sending.writer.clone(),
            retry: sending.retry,
        };
        Self {
            opener,
            wait: sending.wait,
            writer: None,
            queue: VecDeque::new(),
            admitting: None,
            partitions: BTreeMap::new(),
            watching: FuturesUnordered::new(),
        }
    }

    /// Queue `outgoing` for partition `number` and the coordinator of
    /// `load`. A record not sent within the store wait, or not confirmed
    /// within another, is answered as not confirmed, so the requests
    /// waiting on it end.
    pub(super) fn queue(&mut self, number: u32, load: u64, outgoing: Outgoing) {
        let due = Instant::now() + self.wait;
        let queued = Queued {
            number,
            load,
            outgoing,
            due,
        };
        self.queue.push_back(queued);
    }

    /// Drop the queued records of coordinators that `current` no longer
    /// names: their requests ended with the coordinator.
    pub(super) fn retain(&mut self, current: impl Fn(u32, u64) -> bool) {
        self.queue
            .retain(|queued| current(queued.number, queued.load));
    }

    /// Wait for outcomes and move every one that is ready to `done`.
    /// `false` while nothing is queued or in flight. Dropping the future
    /// loses nothing: the admission and the confirmations wait in `self`.
    pub(super) async fn next(&mut self, done: &mut Vec<Written>) -> bool {
        std::future::poll_fn(|cx| self.poll_next(cx, done)).await
    }

    fn poll_next(&mut self, cx: &mut Context<'_>, done: &mut Vec<Written>) -> Poll<bool> {
        if self.admitting.is_none() && !self.queue.is_empty() {
            let taken = self.queue.len().min(ADMITS);
            let run = self.queue.drain(..taken).collect();
            self.admitting = Some(self.admit(run));
        }
        if let Some(admitting) = self.admitting.as_mut()
            && let Poll::Ready(run) = admitting.as_mut().poll(cx)
        {
            self.admitting = None;
            self.ran(run, done);
            if !self.queue.is_empty() {
                // The next run starts at the next turn.
                cx.waker().wake_by_ref();
            }
        }
        while let Poll::Ready(Some(watched)) = self.watching.poll_next_unpin(cx) {
            self.watched(watched, done);
        }
        if !done.is_empty() {
            Poll::Ready(true)
        } else if self.admitting.is_none() && self.queue.is_empty() && self.watching.is_empty() {
            Poll::Ready(false)
        } else {
            Poll::Pending
        }
    }

    /// The admission of `run`, with the writer, opening one if there is
    /// none, until the oldest record's `due`.
    fn admit(&mut self, mut run: VecDeque<Queued>) -> Admission {
        let writer = self.writer.take().ok_or_else(|| self.opener.clone());
        let (topic, wait) = (self.opener.topic, self.wait);
        Box::pin(async move {
            let mut ran = Run {
                writer: None,
                flying: Vec::with_capacity(run.len()),
                unsent: Vec::new(),
                rest: VecDeque::new(),
            };
            let writer = match writer {
                Ok(writer) => Some(writer),
                Err(opener) => match run.front() {
                    Some(oldest) => opener.open(oldest.due).await,
                    None => None,
                },
            };
            if let Some(writer) = writer {
                ran.send(writer, run, topic, wait).await;
            } else {
                // The oldest record waited for the writer; the next run
                // opens another for the rest.
                ran.unsent
                    .extend(run.pop_front().map(|oldest| oldest.unsent()));
                ran.rest = run;
            }
            ran
        })
    }

    /// Take the writer back from `run`, queue its untried records again,
    /// and watch the records the writer took.
    fn ran(&mut self, run: Run, done: &mut Vec<Written>) {
        let Run {
            writer,
            flying,
            unsent,
            rest,
        } = run;
        self.writer = writer;
        done.extend(unsent);
        for queued in rest.into_iter().rev() {
            self.queue.push_front(queued);
        }
        for flying in flying {
            let partition = self.partitions.entry(flying.number).or_default();
            if partition.watched {
                partition.behind.push_back(flying);
            } else {
                partition.watched = true;
                self.watching.push(watch(flying));
            }
        }
    }

    /// Answer a partition's watched record, and with it the records behind
    /// it that are confirmed or due by now. Watch the next.
    fn watched(&mut self, (oldest, offset): (Flying, Option<u64>), done: &mut Vec<Written>) {
        let number = oldest.number;
        let answered = done.len();
        done.push(oldest.written(offset));
        if let Some(partition) = self.partitions.get_mut(&number)
            && let Some(next) = partition.answered(done)
        {
            self.watching.push(watch(next));
        }
        let lost = (done[answered..].iter())
            .filter(|written| written.offset.is_none())
            .count();
        if lost > 0 {
            eprintln!(
                "ozzy-kafka: topic {} partition {number}: {lost} stores not confirmed",
                self.opener.topic
            );
        }
    }
}

impl Partition {
    /// Answer the records behind the oldest that are confirmed or due by
    /// now. The first other one is the next to watch.
    fn answered(&mut self, done: &mut Vec<Written>) -> Option<Flying> {
        let mut now = None;
        while let Some(next) = self.behind.pop_front() {
            let offset = match next.pending.try_confirmed() {
                Some(confirmed) => confirmed.ok().map(|receipt| receipt.record.offset),
                None if next.due <= *now.get_or_insert_with(Instant::now) => None,
                None => return Some(next),
            };
            done.push(next.written(offset));
        }
        self.watched = false;
        None
    }
}

impl Run {
    /// Send `run` to `writer`, oldest first, each record by its `due`.
    /// The writer stays unless it fails; the records behind a failure go
    /// to the next run.
    async fn send(
        &mut self,
        mut writer: SharedTopicWriter,
        mut run: VecDeque<Queued>,
        topic: &str,
        wait: Duration,
    ) {
        let mut now = Instant::now();
        while let Some(queued) = run.pop_front() {
            let unsent = queued.unsent();
            if queued.due <= now {
                eprintln!("ozzy-kafka: topic {topic}: store not sent in time");
                self.unsent.push(unsent);
                continue;
            }
            let input = RecordInput::multipart(queued.outgoing.message, queued.outgoing.parts);
            let mut sending = pin!(writer.send_to_partition(input, unsent.number));
            // A writer with room takes the record at once; only a wait for
            // room needs a timer and a fresh clock.
            let sent = match futures::poll!(sending.as_mut()) {
                Poll::Ready(sent) => Ok(sent),
                Poll::Pending => {
                    let sent = tokio::time::timeout_at(queued.due, sending).await;
                    now = Instant::now();
                    sent
                }
            };
            match sent {
                Ok(Ok(pending)) => self.flying.push(Flying {
                    number: unsent.number,
                    load: unsent.load,
                    id: unsent.id,
                    due: now + wait,
                    pending,
                }),
                Ok(Err(failure)) => {
                    eprintln!("ozzy-kafka: topic {topic}: store failed: {failure}");
                    self.unsent.push(unsent);
                    self.rest = run;
                    return;
                }
                Err(_) => {
                    eprintln!("ozzy-kafka: topic {topic}: store not sent in time");
                    self.unsent.push(unsent);
                }
            }
        }
        self.writer = Some(writer);
    }
}

impl Queued {
    /// The outcome of a record not sent.
    const fn unsent(&self) -> Written {
        Written {
            number: self.number,
            load: self.load,
            id: self.outgoing.id,
            offset: None,
        }
    }
}

impl Flying {
    const fn written(&self, offset: Option<u64>) -> Written {
        Written {
            number: self.number,
            load: self.load,
            id: self.id,
            offset,
        }
    }
}

/// The wait for `flying`'s confirmation, until its `due`.
fn watch(flying: Flying) -> Watch {
    Box::pin(async move {
        let confirmed = tokio::time::timeout_at(flying.due, flying.pending.confirmed()).await;
        let receipt = confirmed.ok().and_then(Result::ok);
        (flying, receipt.map(|receipt| receipt.record.offset))
    })
}

impl Opener {
    /// A writer of the topic, or `None` if none opens by `due`.
    async fn open(self, due: Instant) -> Option<SharedTopicWriter> {
        let topic = self.topic;
        let opening = SharedTopicWriter::open(&self.links, topic, self.config, self.retry);
        match tokio::time::timeout_at(due, opening).await {
            Ok(Ok(opened)) => Some(opened),
            Ok(Err(failure)) => {
                eprintln!("ozzy-kafka: topic {topic}: no writer: {failure}");
                None
            }
            Err(_) => {
                eprintln!("ozzy-kafka: topic {topic}: no writer in time");
                None
            }
        }
    }
}

impl std::fmt::Debug for Writing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let flying: usize = (self.partitions.values())
            .map(|partition| partition.behind.len() + usize::from(partition.watched))
            .sum();
        f.debug_struct("Writing")
            .field("open", &self.writer.is_some())
            .field("queued", &self.queue.len())
            .field("admitting", &self.admitting.is_some())
            .field("flying", &flying)
            .finish_non_exhaustive()
    }
}
