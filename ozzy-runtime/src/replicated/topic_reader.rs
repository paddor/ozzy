//! Topic-wide merged records over shared SUB delivery and authoritative PEER replay.

mod closing;
mod config;
pub use config::{PartitionPosition, ReaderStart, TopicCheckpoint, TopicReaderConfig};
mod decoder;
mod error;
mod parked;
mod ready;
pub use error::ReaderError;
mod cursor;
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
    task::{Context, Poll},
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
    /// Original multipart bytes, decoded at this application boundary.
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

/// Polls one [`TopicReader::try_next`] makes at most while the reader
/// stages received frames.
const TRY_POLLS: usize = 64;

/// What ended one wait of `TopicReader::wait`.
enum Woke<I> {
    Polled(Result<Option<TopicRecord>, TopicReaderError>),
    Interrupted(I),
    Failed(TopicReaderError),
    Again,
}

/// Bounded topic reader sharing the SDK's broker connections with other readers
/// and writers. Cancellation retains subscription, source, and delivery state.
pub struct TopicReader {
    links: BrokerLinks,
    routes: TopicRoutes,
    clock: OwnerClock,
    refresh: Duration,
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
    closed_checkpoint: Option<TopicCheckpoint>,
    closed_stats: Option<TopicReaderStats>,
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
        if refresh < Duration::from_millis(1) || refresh > Duration::from_hours(24) {
            return Err(TopicReaderError::Configuration);
        }
        let links = routes.links().clone();
        Ok(Self {
            clock: links.clock(),
            links,
            routes,
            refresh,
            cursors: Vec::new(),
            input: std::sync::Arc::default(),
            timer: OwnerTimer::default(),
            sweep: Sweep::default(),
            decoder: Decoder::default(),
            parked: Parked::default(),
            failed: false,
            closed: false,
            closing: None,
            closed_checkpoint: None,
            closed_stats: None,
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
        let partition = self
            .routes
            .metadata()
            .partition(number)
            .ok_or(TopicReaderError::Configuration)?;
        if self.closed || self.cursors.iter().any(|cursor| cursor.number == number) {
            return Err(TopicReaderError::Configuration);
        }
        self.routes.interest(number)?;
        self.cursors.push(Cursor::new(
            &self.links,
            partition,
            ozzy_proto::reader::Start::Offset(from.get()),
            self.refresh,
            &self.input,
        )?);
        self.sweep.reset(self.cursors.len());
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
    pub async fn open(
        links: BrokerLinks,
        topic: &str,
        config: TopicReaderConfig,
    ) -> Result<Self, TopicReaderError> {
        if config.refresh < Duration::from_millis(1) || config.refresh > Duration::from_hours(24) {
            return Err(TopicReaderError::Configuration);
        }
        let metadata = links.topic(topic).await?;
        let selected = config.selected(&metadata)?;
        let clock = links.clock();
        let routes = links.reader_routes(metadata).await?;
        let input = std::sync::Arc::new(crate::signal::StateSignal::default());
        let mut cursors = Vec::with_capacity(selected.len());
        for number in selected {
            routes.interest(number)?;
            let from = config.start.partition_start(number)?;
            cursors.push(Cursor::new(
                &links,
                routes
                    .metadata()
                    .partition(number)
                    .ok_or(TopicReaderError::Configuration)?,
                from,
                config.refresh,
                &input,
            )?);
        }
        Ok(Self {
            links,
            routes,
            clock,
            refresh: config.refresh,
            cursors,
            input,
            timer: OwnerTimer::default(),
            sweep: Sweep::default(),
            decoder: Decoder::default(),
            parked: Parked::default(),
            failed: false,
            closed: false,
            closing: None,
            closed_checkpoint: None,
            closed_stats: None,
        })
    }

    /// Wait for one individual record. A slow or unreachable partition leaves
    /// other partitions runnable. Cancellation never advances a checkpoint.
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
        // wakeup depends on these polls.
        match ready::ready(TRY_POLLS, |cx| self.poll(&|_| true, cx)) {
            Some(Ok(record)) => Ok(Some(record)),
            Some(Err(error)) => {
                self.failed = true;
                Err(error)
            }
            None => Ok(None),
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
    /// [`Self::position`] knows each. A record that arrives meanwhile
    /// stays for [`Self::next`] and [`Self::try_next`].
    pub async fn subscribed(&mut self) -> Result<(), TopicReaderError> {
        if self.failed || self.closed {
            return Err(TopicReaderError::Closed);
        }
        let known = |cursors: &[Cursor]| cursors.iter().all(|cursor| cursor.position().is_some());
        loop {
            let waiting: Vec<u32> = (self.cursors.iter())
                .filter(|cursor| cursor.position().is_none())
                .map(|cursor| cursor.number)
                .collect();
            if waiting.is_empty() {
                return Ok(());
            }
            let gate = |number| waiting.contains(&number);
            let never = std::pin::pin!(std::future::pending::<std::convert::Infallible>());
            match self.wait(&gate, &known, never).await {
                // Its partition's subscription is accepted now.
                Ok(Ok(Some(record))) => self.parked.push(record),
                Ok(Ok(None)) => return Ok(()),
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
        // A received record needs no wait, so it skips the capacity scan
        // over every cursor below. That scan comes before any wait.
        if let Poll::Ready(result) = poll_fn(|cx| Poll::Ready(self.poll_or(gate, stop, cx))).await {
            if result.is_err() {
                self.failed = true;
            }
            return Ok(result);
        }
        loop {
            let seen = (self.input.generation(), self.links.reader_generation());
            let routes_seen = self.routes.generation();
            // A cursor without frame permits waits for their release. Raise
            // the wait before polling, so a release in between is seen.
            let capacity = self.cursors.iter().any(Cursor::waiting_for_capacity);
            if capacity {
                self.links.want_reader_capacity();
            }
            // Received records still pass through the cursor's source fences.
            // Capture generations first so an empty poll cannot lose a wakeup.
            if let Poll::Ready(result) =
                poll_fn(|cx| Poll::Ready(self.poll_or(gate, stop, cx))).await
            {
                if result.is_err() {
                    self.failed = true;
                }
                return Ok(result);
            }
            if !capacity && self.cursors.iter().any(Cursor::waiting_for_capacity) {
                continue;
            }
            let deadline = self.gated_deadline(gate);
            let links = self.links.clone();
            let routes = self.routes.clone();
            let input = self.input.clone();
            let clock = self.clock.clone();
            let mut timer = std::mem::take(&mut self.timer);
            let woke = tokio::select! {
                result = poll_fn(|cx| self.poll_or(gate, stop, cx)) => Woke::Polled(result),
                interrupted = interrupt.as_mut() => Woke::Interrupted(interrupted),
                () = input.changed_after(seen.0) => Woke::Again,
                () = links.reader_changed_after(seen.1) => Woke::Again,
                result = routes.changed_after(routes_seen) => match result {
                    Ok(()) => Woke::Again,
                    Err(error) => Woke::Failed(error.into()),
                },
                // Without a deadline, retained payloads can consume every
                // frame permit. Alias release wakes through reader_changed_after.
                () = clock.until_due_kept(&mut timer, deadline) => Woke::Again,
                () = links.closed() => Woke::Failed(links.closed_error().into()),
            };
            self.timer = timer;
            match woke {
                Woke::Polled(result) => {
                    if result.is_err() {
                        self.failed = true;
                    }
                    return Ok(result);
                }
                Woke::Interrupted(interrupted) => return Err(interrupted),
                Woke::Failed(error) => return Ok(Err(error)),
                Woke::Again => {}
            }
        }
    }

    /// [`Self::poll`], ready with `None` once `stop` holds instead.
    fn poll_or(
        &mut self,
        gate: &impl Fn(u32) -> bool,
        stop: &impl Fn(&[Cursor]) -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<TopicRecord>, TopicReaderError>> {
        match self.poll(gate, cx) {
            Poll::Ready(result) => Poll::Ready(result.map(Some)),
            Poll::Pending if stop(&self.cursors) => Poll::Ready(Ok(None)),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll(
        &mut self,
        gate: &impl Fn(u32) -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<TopicRecord, TopicReaderError>> {
        let count = self.cursors.len();
        if count == 0 {
            return Poll::Pending;
        }
        // Both generations only grow, so their sum changes with either.
        let input = (
            self.input
                .generation()
                .wrapping_add(self.links.reader_generation()),
            self.routes.generation(),
        );
        let now = VisitTime::new(&self.clock);
        for _ in 0..self.sweep.visits(count, 16) {
            let index = self.sweep.step(count);
            if !gate(self.cursors[index].number) {
                self.sweep.passed();
                continue;
            }
            let observed = Observed { input, now: &now };
            match self.cursors[index].poll(&self.routes, &mut self.decoder, observed, cx) {
                Poll::Ready(Ok(record)) => {
                    self.sweep.delivered(index, count);
                    return Poll::Ready(Ok(record));
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => self.sweep.passed(),
            }
        }
        if self.sweep.unfinished() {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }

    /// Positions advance only when individual records reach this caller.
    pub fn checkpoint(&self) -> TopicCheckpoint {
        if let Some(checkpoint) = &self.closed_checkpoint {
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
        if let Some(stats) = self.closed_stats {
            return stats;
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

    /// Validate application processing for one delivered partition and report it
    /// during active PEER replay. Live delivery has no broker subscription to
    /// observe. This never claims durable application processing.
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

    /// Close only this reader's subscriptions. Shared writers and links remain usable.
    pub fn close(
        &mut self,
    ) -> impl std::future::Future<Output = Result<(), TopicReaderError>> + Send + 'static + use<>
    {
        self.closed = true;
        let closing = if let Some(closing) = &self.closing {
            closing.clone()
        } else {
            self.closed_checkpoint = Some(self.checkpoint());
            self.closed_stats = Some(self.stats());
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
    #[error("partition {partition}: ambiguous record ID at offsets {first:?}..{last:?}")]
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
    #[error("partition {partition} records expired; earliest offset {earliest:?}")]
    RetentionGap {
        /// Numeric partition.
        partition: u32,
        /// First retained offset.
        earliest: Offset,
    },
    /// Broker link or protocol failed.
    #[error(transparent)]
    Broker(#[from] BrokerLinkError),
    /// Bounded record decoder rejected a delivery.
    #[error(transparent)]
    Reader(#[from] ReaderError),
}
