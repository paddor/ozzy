//! Topic-wide merged records over shared SUB delivery and authoritative PEER replay.

mod closing;
mod config;
use config::check_refresh;
pub use config::{PartitionPosition, ReaderStart, TopicCheckpoint, TopicReaderConfig};
mod cursor;
mod decoder;
mod parked;
mod sweep;
use super::{
    BrokerLinkError, BrokerLinks, RouteGeneration, TopicRoutes,
    broker_links::{OwnerClock, OwnerTimer},
};
use bytes::Bytes;
use closing::Closing;
use cursor::{Cursor, Observed, VisitTime};
use decoder::Decoder;
pub use ozzy_proto::data::RecordPayload;
pub use ozzy_proto::reader::IdPolicy;
use ozzy_proto::{MessageId, Offset, PartitionIncarnation, TopicId};
use parked::Parked;
use std::{
    future::poll_fn,
    task::{Context, Poll, Waker},
    time::Duration,
};
use sweep::Sweep;

/// One original confirmed record. Ordering is per partition, never topic-wide.
#[derive(Debug, Clone)]
pub struct TopicRecord {
    /// Topic incarnation.
    pub topic: TopicId,
    /// Numeric partition, useful for receipts and checkpoints.
    pub partition: u32,
    /// Persistent partition incarnation.
    pub incarnation: PartitionIncarnation,
    /// Global offset within this partition.
    pub offset: Offset,
    /// Original writer identity, independent of batching.
    pub message_id: MessageId,
    /// Original multipart bytes. They may share their batch's receive buffer,
    /// and a partition stops receiving while kept records hold all of its
    /// buffers: copy what you keep for long.
    pub payload: RecordPayload,
}

/// Actual delivery paths of individual records returned by this reader.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopicReaderStats {
    /// Records delivered through broker PUB and SDK SUB.
    pub live_records: u64,
    /// Records delivered through authoritative PEER replay.
    pub replayed_records: u64,
    /// Live publications that arrived past a gap and switched to replay.
    pub live_gaps: u64,
}

/// What one wait of `TopicReader::wait` ended with: a record, or `None`
/// when its stop condition held.
type Waited<I> = Result<Result<Option<TopicRecord>, TopicReaderError>, I>;

/// Received frames and replies one poll takes at most before it lets the
/// task's others run.
const POLL_INPUTS: usize = 64;

/// What ended one wait of `TopicReader::wait`.
enum Woke<I> {
    Interrupted(I),
    Failed(TopicReaderError),
    Again,
}

/// Bounded topic reader sharing the SDK's broker connections with other readers
/// and writers. Cancellation retains subscription, source, and delivery state.
/// Each partition's records come once and in offset order, also across lost
/// connections and leader changes. No broker stores how far a reader got.
pub struct TopicReader {
    links: BrokerLinks,
    routes: TopicRoutes,
    clock: OwnerClock,
    refresh: Duration,
    /// Whether it reads every partition, also those the topic gets later.
    whole: bool,
    cursors: Vec<Cursor>,
    /// Input of this reader's inboxes, so another reader's records do not
    /// wake it.
    input: std::sync::Arc<crate::signal::StateSignal>,
    /// The wait for the earliest cursor deadline, kept across `next` calls.
    timer: OwnerTimer,
    sweep: Sweep,
    decoder: Decoder,
    parked: Parked,
    failed: bool,
    closed: bool,
    closing: Option<std::sync::Arc<Closing>>,
    /// How far it got when it closed.
    last: Option<(TopicCheckpoint, TopicReaderStats)>,
}

/// Ready once its task is polled again, whatever woke it.
async fn woken() {
    let mut waited = false;
    poll_fn(|_| {
        if std::mem::replace(&mut waited, true) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

impl std::fmt::Debug for TopicReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicReader")
            .field("topic", &self.routes.metadata().name())
            .field("partitions", &self.cursors.len())
            .finish_non_exhaustive()
    }
}

impl TopicReader {
    /// Next owner deadline, including a refused subscription's backoff.
    #[cfg(test)]
    pub(crate) fn deadline(&self) -> Option<Duration> {
        self.gated_deadline(&|_| true)
    }

    fn gated_deadline(&self, gate: &impl Fn(u32) -> bool) -> Option<Duration> {
        self.cursors
            .iter()
            .filter(|cursor| gate(cursor.number))
            .filter_map(Cursor::deadline)
            .min()
    }

    /// Empty reader whose sources an owner attaches at exact cursors.
    /// `routes` come from [`BrokerLinks::reader_routes`].
    pub(in crate::replicated) fn sources(
        routes: TopicRoutes,
        refresh: Duration,
    ) -> Result<Self, TopicReaderError> {
        check_refresh(refresh)?;
        let links = routes.links().clone();
        Ok(Self {
            clock: links.clock(),
            links,
            routes,
            refresh,
            whole: false,
            cursors: Vec::new(),
            input: std::sync::Arc::default(),
            timer: OwnerTimer::default(),
            sweep: Sweep::default(),
            decoder: Decoder::default(),
            parked: Parked::default(),
            failed: false,
            closed: false,
            closing: None,
            last: None,
        })
    }

    pub(in crate::replicated) fn routes(&self) -> &TopicRoutes {
        &self.routes
    }

    pub(in crate::replicated) fn policy(&self) -> ozzy_proto::append::Policy {
        self.routes.metadata().policy()
    }

    /// Start delivering one partition at an exact exclusive cursor.
    pub(in crate::replicated) fn attach(
        &mut self,
        number: u32,
        from: Offset,
    ) -> Result<(), TopicReaderError> {
        if self.closed || self.cursors.iter().any(|cursor| cursor.number == number) {
            return Err(TopicReaderError::Configuration);
        }
        self.read(number, ozzy_proto::reader::Start::Offset(from.get()))
    }

    /// Start delivering one more partition from `start`.
    fn read(
        &mut self,
        number: u32,
        start: ozzy_proto::reader::Start,
    ) -> Result<(), TopicReaderError> {
        let partition = self.routes.metadata().partition(number);
        self.routes.interest(number)?;
        self.cursors.push(Cursor::new(
            &self.links,
            partition.ok_or(TopicReaderError::Configuration)?,
            start,
            self.refresh,
            &self.input,
        )?);
        self.sweep.reset(self.cursors.len());
        Ok(())
    }

    /// Know the partitions the topic has by now. A reader of the whole topic
    /// reads those it got since from their first record: none of them was
    /// there when it chose where to start, or the broker that answered was
    /// behind. Costs a load while there are none.
    pub(in crate::replicated) fn follow(&mut self) -> Result<(), TopicReaderError> {
        let Some(routes) = self.routes.grown()? else {
            return Ok(());
        };
        let first = self.routes.metadata().partition_count() as u32;
        self.routes = routes;
        if self.whole {
            for number in first..self.routes.metadata().partition_count() as u32 {
                self.read(number, ozzy_proto::reader::Start::Earliest)?;
            }
        }
        Ok(())
    }

    /// Stop delivering one partition. Its subscription closes in the background.
    pub(in crate::replicated) fn detach(&mut self, number: u32) {
        let Some(index) = self
            .cursors
            .iter()
            .position(|cursor| cursor.number == number)
        else {
            return;
        };
        let cursor = self.cursors.swap_remove(index);
        self.sweep.reset(self.cursors.len());
        drop(Closing::start(&self.links, vec![cursor]));
    }

    /// Look up the topic and register all selected interests without waiting for
    /// every broker. `next` establishes independent partition subscriptions.
    /// Without a filter, a reader notices within seconds when the topic gets
    /// more partitions and reads those from their first record.
    pub async fn open(
        links: BrokerLinks,
        topic: &str,
        config: TopicReaderConfig,
    ) -> Result<Self, TopicReaderError> {
        check_refresh(config.refresh)?;
        let metadata = links.topic_with(topic, config.named()).await?;
        let routes = links.reader_routes(metadata).await?;
        let selected = config.selected(routes.metadata())?;
        let mut reader = Self::sources(routes, config.refresh)?;
        reader.whole = config.whole();
        for number in selected {
            reader.read(number, config.start.partition_start(number))?;
        }
        Ok(reader)
    }

    /// Wait for one individual record, without a timeout. A slow or unreachable
    /// partition leaves other partitions runnable. Cancellation never advances
    /// a checkpoint. An error ends the reader, but not its [`Self::checkpoint`].
    pub async fn next(&mut self) -> Result<TopicRecord, TopicReaderError> {
        let Ok(result) = self
            .next_or(|_| true, std::future::pending::<std::convert::Infallible>())
            .await;
        result
    }

    /// One individual record that is ready without waiting, or `None`. Drain
    /// ready records this way, then await [`Self::next`] once none is ready.
    pub fn try_next(&mut self) -> Result<Option<TopicRecord>, TopicReaderError> {
        if self.failed || self.closed {
            return Err(TopicReaderError::Closed);
        }
        if let Some(record) = self.parked.take(|_| true) {
            return Ok(Some(record));
        }
        // `next` polls again with its task's waker before it waits, so no
        // wakeup depends on this poll.
        let mut cx = Context::from_waker(Waker::noop());
        match self.poll(self.routes.generation(), &|_| true, &mut cx) {
            Poll::Ready(Ok(record)) => Ok(Some(record)),
            Poll::Ready(Err(error)) => {
                self.failed = true;
                Err(error)
            }
            Poll::Pending => Ok(None),
        }
    }

    /// Deliver only from partitions the gate admits, or return the output of
    /// `interrupt` once it completes. Gated partitions keep their received
    /// records.
    pub(in crate::replicated) async fn next_or<I>(
        &mut self,
        gate: impl Fn(u32) -> bool,
        interrupt: impl std::future::Future<Output = I>,
    ) -> Result<Result<TopicRecord, TopicReaderError>, I> {
        if self.failed || self.closed {
            return Ok(Err(TopicReaderError::Closed));
        }
        if let Some(record) = self.parked.take(&gate) {
            return Ok(Ok(record));
        }
        let mut interrupt = std::pin::pin!(interrupt);
        loop {
            match self.wait(&gate, &|_| false, interrupt.as_mut()).await {
                Ok(Ok(Some(record))) => return Ok(Ok(record)),
                // The stop condition never holds here.
                Ok(Ok(None)) => {}
                Ok(Err(error)) => return Ok(Err(error)),
                Err(interrupted) => return Err(interrupted),
            }
        }
    }

    /// Wait until the broker accepted every partition's subscription, so
    /// [`Self::position`] knows each, and [`ReaderStart::Latest`] misses no
    /// record sent from then on. A record that arrives meanwhile stays for
    /// [`Self::next`] and [`Self::try_next`].
    pub async fn subscribed(&mut self) -> Result<(), TopicReaderError> {
        if self.failed || self.closed {
            return Err(TopicReaderError::Closed);
        }
        loop {
            let waiting: Vec<u32> = (self.cursors.iter())
                .filter(|cursor| cursor.position().is_none())
                .map(|cursor| cursor.number)
                .collect();
            if waiting.is_empty() {
                return Ok(());
            }
            let gate = |number| waiting.contains(&number);
            // The topic may get more partitions meanwhile, to wait for too.
            let count = self.cursors.len();
            let known = |cursors: &[Cursor]| {
                let known = cursors.iter().all(|cursor| cursor.position().is_some());
                known || cursors.len() != count
            };
            let never = std::pin::pin!(std::future::pending::<std::convert::Infallible>());
            match self.wait(&gate, &known, never).await {
                // Its partition's subscription is accepted now.
                Ok(Ok(Some(record))) => self.parked.push(record),
                Ok(Ok(None)) => {}
                Ok(Err(error)) => return Err(error),
                Err(never) => match never {},
            }
        }
    }

    /// Where partition `partition`'s subscription began and how far the
    /// reader knows its records go. `None` until the broker accepts the
    /// subscription, and while the reader subscribes again.
    pub fn position(&self, partition: u32) -> Option<PartitionPosition> {
        let cursor = self
            .cursors
            .iter()
            .find(|cursor| cursor.number == partition);
        cursor.and_then(Cursor::position)
    }

    /// Wait for one record from a partition the gate admits, for `stop`
    /// to hold after a poll (`None`), or for `interrupt`.
    async fn wait<I>(
        &mut self,
        gate: &impl Fn(u32) -> bool,
        stop: &impl Fn(&[Cursor]) -> bool,
        mut interrupt: std::pin::Pin<&mut impl std::future::Future<Output = I>>,
    ) -> Waited<I> {
        // Whether a release of frame permits wakes the reader.
        let mut wants_capacity = false;
        loop {
            // Received records still pass through the cursor's source fences.
            // Capture generations first so an empty poll cannot lose a wakeup.
            let (seen, routes) = (self.input.generation(), self.routes.generation());
            let polled = poll_fn(|cx| Poll::Ready(self.poll_or(routes, gate, stop, cx)));
            if let Poll::Ready(result) = polled.await {
                if result.is_err() {
                    self.failed = true;
                }
                return Ok(result);
            }
            // A cursor without frame permits waits for their release. Raise
            // the wait, then poll again, so a release in between is seen.
            wants_capacity = !wants_capacity
                && (self.cursors.iter()).fold(false, |any, cursor| cursor.want_capacity() | any);
            if wants_capacity {
                continue;
            }
            let deadline = self.gated_deadline(gate);
            let woke = tokio::select! {
                // A cursor's own request, or one that has more to take.
                () = woken() => Woke::Again,
                interrupted = interrupt.as_mut() => Woke::Interrupted(interrupted),
                () = self.input.changed_after(seen) => Woke::Again,
                result = self.routes.changed_after(routes) => match result {
                    Ok(()) => Woke::Again,
                    Err(error) => Woke::Failed(error.into()),
                },
                // Without a deadline, retained payloads can consume every
                // frame permit. Their release wakes through the input signal.
                () = self.clock.until_due_kept(&mut self.timer, deadline) => Woke::Again,
                () = self.links.closed() => Woke::Failed(self.links.closed_error().into()),
            };
            match woke {
                Woke::Interrupted(interrupted) => return Err(interrupted),
                Woke::Failed(error) => return Ok(Err(error)),
                Woke::Again => {}
            }
        }
    }

    /// [`Self::poll`], ready with `None` once `stop` holds instead.
    fn poll_or(
        &mut self,
        routes: RouteGeneration,
        gate: &impl Fn(u32) -> bool,
        stop: &impl Fn(&[Cursor]) -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<TopicRecord>, TopicReaderError>> {
        match self.poll(routes, gate, cx) {
            Poll::Ready(result) => Poll::Ready(result.map(Some)),
            Poll::Pending if stop(&self.cursors) => Poll::Ready(Ok(None)),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Pending without waking the task once every cursor in turn had nothing
    /// to take. One poll visits them all: a wake that comes between two polls
    /// may be for a cursor the first one passed. `routes` was read before, so
    /// it skips cursors that saw the same.
    fn poll(
        &mut self,
        routes: RouteGeneration,
        gate: &impl Fn(u32) -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<TopicRecord, TopicReaderError>> {
        if let Err(error) = self.follow() {
            return Poll::Ready(Err(error));
        }
        let count = self.cursors.len();
        let now = VisitTime::new(&self.clock);
        let (mut idle, mut staged) = (0, 0);
        while idle < count {
            let index = self.sweep.step(count);
            let cursor = &mut self.cursors[index];
            if !gate(cursor.number) {
                self.sweep.passed();
                idle += 1;
                continue;
            }
            let observed = Observed { routes, now: &now };
            match cursor.poll(&self.routes, &mut self.decoder, observed, cx) {
                Poll::Ready(Ok(record)) => {
                    self.sweep.took(index);
                    return Poll::Ready(Ok(record));
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending if cursor.takes_more() => {
                    self.sweep.took(index);
                    idle = 0;
                    staged += 1;
                    if staged == POLL_INPUTS {
                        cx.waker().wake_by_ref();
                        break;
                    }
                }
                Poll::Pending => {
                    self.sweep.passed();
                    idle += 1;
                }
            }
        }
        Poll::Pending
    }

    /// Positions advance only when individual records reach this caller, who
    /// may still be processing them. See [`TopicCheckpoint`].
    pub fn checkpoint(&self) -> TopicCheckpoint {
        if let Some((checkpoint, _)) = &self.last {
            return checkpoint.clone();
        }
        TopicCheckpoint {
            topic: self.routes.metadata().id(),
            positions: self
                .cursors
                .iter()
                .map(|cursor| {
                    // A parked record has not reached the caller yet.
                    let next = self.parked.first(cursor.number).unwrap_or(cursor.next);
                    (cursor.number, Offset::new(next))
                })
                .collect(),
        }
    }

    /// Count actual returned records by transport path, without inferring
    /// publication receipt from subscription setup or socket admission.
    pub fn stats(&self) -> TopicReaderStats {
        if let Some((_, stats)) = &self.last {
            return *stats;
        }
        self.cursors
            .iter()
            .fold(TopicReaderStats::default(), |mut stats, cursor| {
                stats.live_records += cursor.staged.live_records;
                stats.replayed_records += cursor.staged.replayed_records;
                stats.live_gaps += cursor.staged.live_gaps;
                stats
            })
    }

    /// Tell the broker how far the application processed one partition, for its
    /// information only, during active PEER replay. Without one, this does
    /// nothing. Delivery, checkpoints, and retention do not depend on it.
    pub async fn acknowledge(
        &self,
        partition: u32,
        processed: Option<Offset>,
    ) -> Result<(), TopicReaderError> {
        let cursor = self
            .cursors
            .iter()
            .find(|cursor| cursor.number == partition)
            .ok_or(TopicReaderError::Configuration)?;
        cursor.acknowledge(&self.links, processed).await
    }

    /// Close only this reader's subscriptions. Shared writers and links remain
    /// usable. Takes effect at once; the future only waits for the brokers.
    pub fn close(
        &mut self,
    ) -> impl std::future::Future<Output = Result<(), TopicReaderError>> + Send + 'static + use<>
    {
        self.closed = true;
        let closing = if let Some(closing) = &self.closing {
            closing.clone()
        } else {
            self.last = Some((self.checkpoint(), self.stats()));
            let closing = Closing::start(&self.links, std::mem::take(&mut self.cursors));
            self.closing.insert(closing).clone()
        };
        async move { closing.closed().await }
    }
}

impl Drop for TopicReader {
    fn drop(&mut self) {
        if self.closing.is_none() {
            self.closing = Some(Closing::start(
                &self.links,
                std::mem::take(&mut self.cursors),
            ));
        }
    }
}

/// Topic lookup, source validation, or reader delivery failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TopicReaderError {
    /// No match survives retention, or the ID was never present.
    #[error("partition {partition}: record ID not found in retained history")]
    RecordNotFound {
        /// Numeric topic partition.
        partition: u32,
        /// Earliest currently retained offset.
        earliest: Offset,
    },
    /// Multiple retained records carry the ID; choose a duplicate policy explicitly.
    #[error("partition {partition}: ambiguous record ID at offsets {first}..{last}")]
    AmbiguousRecordId {
        /// Numeric topic partition.
        partition: u32,
        /// Oldest retained match.
        first: Offset,
        /// Newest retained match.
        last: Offset,
    },
    /// Invalid filter, checkpoint, or bounds.
    #[error("invalid topic reader configuration")]
    Configuration,
    /// Reader closed or previously failed.
    #[error("topic reader closed")]
    Closed,
    /// Requested records expired. Never skip them implicitly.
    #[error("partition {partition} records expired; earliest offset {earliest}")]
    RetentionGap {
        /// Numeric partition.
        partition: u32,
        /// First retained offset.
        earliest: Offset,
    },
    /// Broker link or protocol failed.
    #[error(transparent)]
    Broker(#[from] BrokerLinkError),
    /// A delivery does not match the live subscription.
    #[error("read response does not match request")]
    Response,
}
