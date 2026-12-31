//! Automatic consumer-group membership over shared broker links.
//!
//! A background owner joins the group's coordinator, heartbeats owned sources,
//! and relays committed targets to their source leaders. The reader delivers
//! each activated source from its captured cursor through one processing
//! window, and releases revoked sources after they drain or a bounded deadline.

mod membership;
mod pending;
mod reconcile;
mod sources;

use super::{
    BrokerLinkError, BrokerLinks, PendingProgress, ProcessingIdentity, ProcessingToken,
    ProgressError, RetryPolicy, TopicReader, TopicReaderError, TopicRecord,
    processing::{driver, window::Window},
};
use crate::signal::{CloseSignal, StateSignal};
use membership::{Failure, Settings, View};
use ozzy_proto::{ConsumerMemberId, Offset, PartitionIncarnation, group};
use pending::Pending;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{Semaphore, watch};

/// First position of a group that has no persisted cursor for a source yet.
pub use ozzy_proto::group::Start as GroupStart;

/// Group reader configuration. Use [`Self::new`] for the documented defaults.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GroupReaderConfig {
    /// Application member identity, stable across restarts of this worker.
    /// A newer instance with the same identity fences this one.
    pub member: ConsumerMemberId,
    /// Creation selector, used only when this join creates the group.
    pub start: GroupStart,
    /// Membership heartbeat interval, below the broker membership timeout.
    /// Heartbeats follow at the first backoff of `retry` while the join or a
    /// source that another member releases is pending.
    pub heartbeat: Duration,
    /// Delivered but unconfirmed records per owned source.
    pub window: usize,
    /// Local bound for confirming a revoked source's acknowledgments.
    pub drain: Duration,
    /// Time between progress commits of one source. One commit carries every
    /// acknowledgment of the interval. A commit starts sooner once a quarter
    /// of the window waits for one, and a draining source commits at once.
    /// Zero commits whenever the previous one confirmed.
    pub commit_interval: Duration,
    /// Reader refresh after silence or an unavailable leader.
    pub refresh: Duration,
    /// Request timeout and backoff for membership, activation, and progress.
    pub retry: RetryPolicy,
}

impl GroupReaderConfig {
    /// Earliest creation position, one-second heartbeats, 4096-record windows,
    /// a five-second drain bound, and a 50 ms commit interval.
    pub fn new(member: ConsumerMemberId) -> Self {
        Self {
            member,
            start: GroupStart::Earliest,
            heartbeat: Duration::from_secs(1),
            window: 4096,
            drain: Duration::from_secs(5),
            commit_interval: Duration::from_millis(50),
            refresh: Duration::from_millis(100),
            retry: RetryPolicy::default(),
        }
    }

    fn validate(&self, name: &str) -> Result<(), GroupReaderError> {
        if name.is_empty()
            || name.len() > group::MAX_NAME_BYTES
            || self.member.as_bytes() == &[0; 16]
            || self.heartbeat < Duration::from_millis(1)
            || self.heartbeat >= Duration::from_secs(10)
            || self.window == 0
            || self.window > 1 << 24
            || self.drain > Duration::from_hours(1)
            || self.commit_interval > Duration::from_secs(10)
            || self.retry.validate().is_err()
        {
            return Err(GroupReaderError::Configuration);
        }
        Ok(())
    }
}

/// One delivered record with the token that acknowledges its processing.
#[derive(Debug)]
pub struct GroupRecord {
    /// Original confirmed record.
    pub record: TopicRecord,
    /// Submit through [`GroupReader::acknowledge`] after processing.
    pub token: ProcessingToken,
}

/// Group membership or delivery failed. No error advances a group cursor.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GroupReaderError {
    /// Invalid name, member identity, or bounds.
    #[error("invalid group reader configuration")]
    Configuration,
    /// Reader closed or previously failed.
    #[error("group reader closed")]
    Closed,
    /// A stale membership instance was fenced. The background owner rejoins
    /// automatically; tokens from the old instance remain fenced.
    #[error("group membership is fenced")]
    Fenced,
    /// The group incarnation this reader joined was deleted. The reader
    /// stops; a new reader with the same name creates a new incarnation.
    #[error("consumer group was deleted")]
    Deleted,
    /// The creation offset is outside a source's confirmed retained history.
    #[error("partition {partition}: {position}")]
    InitialPosition {
        /// Numeric topic partition.
        partition: u32,
        /// Requested cursor and the source's confirmed bounds.
        position: group::InitialPosition,
    },
    /// The group's persisted cursor precedes retained history. Never skipped.
    #[error("partition {partition}: cursor {cursor} precedes retained history {retained_from}")]
    HistoryExpired {
        /// Numeric topic partition.
        partition: u32,
        /// Persisted exclusive cursor.
        cursor: Offset,
        /// Earliest retained offset.
        retained_from: Offset,
    },
    /// Record delivery failed.
    #[error(transparent)]
    Reader(#[from] TopicReaderError),
    /// Broker link or protocol failed.
    #[error(transparent)]
    Broker(#[from] BrokerLinkError),
    /// Processing progress failed for an owned source.
    #[error(transparent)]
    Progress(#[from] ProgressError),
}

impl From<Failure> for GroupReaderError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Fenced => Self::Fenced,
            Failure::Closed => Self::Closed,
            Failure::Deleted => Self::Deleted,
            Failure::InitialPosition {
                partition,
                position,
            } => Self::InitialPosition {
                partition,
                position,
            },
            Failure::Response => Self::Broker(BrokerLinkError::Response),
            Failure::Broker(error) => Self::Broker(error.error()),
        }
    }
}

#[derive(Debug)]
struct Source {
    number: u32,
    partition: PartitionIncarnation,
    plan_revision: u64,
    epoch: u64,
    window: Window,
    stop: CloseSignal,
}

#[derive(Debug)]
struct Draining {
    source: Source,
}

/// Consumer-group reader sharing the SDK's broker links. Each owned source
/// has one processing window; acknowledgments confirm cumulatively.
pub struct GroupReader {
    reader: TopicReader,
    config: GroupReaderConfig,
    budget: Arc<Semaphore>,
    /// Partitions that `budget` has room for.
    budgeted: usize,
    view: watch::Receiver<View>,
    observations: watch::Sender<Vec<sources::Observation>>,
    activity: Arc<StateSignal>,
    pending: Pending,
    leave: CloseSignal,
    membership: Option<tokio::task::JoinHandle<()>>,
    group: Option<ozzy_proto::ConsumerGroupId>,
    generation: u64,
    sources: BTreeMap<u32, Source>,
    draining: Vec<Draining>,
    failed: bool,
}

impl std::fmt::Debug for GroupReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupReader")
            .field("member", &self.config.member)
            .field("sources", &self.sources.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl GroupReader {
    /// Look up the topic and join `name` in the background. `next` delivers
    /// records once the coordinator assigns and a source activates them. The
    /// group shares partitions that the topic gets later too, and reads them
    /// from their first record, wherever it started on the others.
    pub async fn open(
        links: BrokerLinks,
        topic: &str,
        name: &str,
        config: GroupReaderConfig,
    ) -> Result<Self, GroupReaderError> {
        config.validate(name)?;
        links.require_groups()?;
        let metadata = links.topic(topic).await?;
        let partitions = metadata.partition_count();
        if partitions == 0 || partitions > group::MAX_PARTITIONS {
            return Err(GroupReaderError::Configuration);
        }
        let routes = links.reader_routes(metadata).await?;
        let reader = TopicReader::sources(routes.clone(), config.refresh)?;
        let (view_sender, view) = watch::channel(View::default());
        let (observations, sources_receiver) = watch::channel(Vec::new());
        let leave = CloseSignal::default();
        let activity = Arc::new(StateSignal::default());
        let membership = membership::start(
            routes,
            Settings {
                name: name.to_owned(),
                member: config.member,
                initial: config.start,
                heartbeat: config.heartbeat,
                drain: config.drain,
                retry: config.retry,
            },
            membership::Channels {
                view: view_sender,
                sources: sources_receiver,
                leave: leave.clone(),
                activity: activity.clone(),
            },
        );
        let mut group = Self {
            reader,
            config,
            budget: Arc::new(Semaphore::new(0)),
            budgeted: 0,
            view,
            observations,
            activity,
            pending: Pending::default(),
            leave,
            membership: Some(membership),
            group: None,
            generation: 0,
            sources: BTreeMap::new(),
            draining: Vec::new(),
            failed: false,
        };
        group.reserve()?;
        Ok(group)
    }

    /// Have room for the windows of every partition the reader knows: each
    /// source window and its shared confirmation state twice, as a revoked copy
    /// can still drain while the same source activates again.
    fn reserve(&mut self) -> Result<(), GroupReaderError> {
        let partitions = self.reader.routes().metadata().partition_count();
        let added = partitions - self.budgeted;
        let bytes = added
            .checked_mul(2)
            .and_then(|count| count.checked_mul(Window::reservation_bytes(self.config.window)?))
            .filter(|bytes| {
                let total = self.budget.available_permits().checked_add(*bytes);
                total.is_some_and(|total| total <= Semaphore::MAX_PERMITS)
            })
            .ok_or(GroupReaderError::Configuration)?;
        self.budget.add_permits(bytes);
        self.budgeted = partitions;
        Ok(())
    }

    /// When a refused activation retries.
    #[cfg(test)]
    pub(crate) fn activation_retry(&self) -> Option<Duration> {
        self.view.borrow().retry
    }

    /// Whether an activation waits for a free reader slot.
    #[cfg(test)]
    pub(crate) fn waits_for_slot(&self) -> bool {
        self.pending.slotless()
    }

    /// Numeric partitions currently delivered to this member.
    pub fn partitions(&self) -> Vec<u32> {
        self.sources.keys().copied().collect()
    }

    /// Wait for one record of an owned source. Cancellation retains delivery
    /// state; a record is never returned twice by this instance.
    pub async fn next(&mut self) -> Result<GroupRecord, GroupReaderError> {
        loop {
            if self.failed {
                return Err(GroupReaderError::Closed);
            }
            let seen = self.activity.generation();
            if let Err(error) = self.reconcile() {
                self.fail();
                return Err(error);
            }
            let Self {
                reader,
                sources,
                activity,
                pending,
                ..
            } = self;
            let links = reader.routes().links().clone();
            let changed = async {
                tokio::select! {
                    () = activity.changed_after(seen) => {}
                    () = links.reader_slot_free(), if pending.slotless() => {}
                }
            };
            let gate = |number| {
                sources
                    .get(&number)
                    .is_some_and(|source| source.window.has_capacity())
            };
            let record = match reader.next_or(gate, changed).await {
                Err(()) => continue,
                Ok(Ok(record)) => record,
                Ok(Err(error)) => {
                    self.fail();
                    return Err(error.into());
                }
            };
            // A source revoked after the gate no longer owns this record.
            let Some(source) = self.sources.get_mut(&record.partition) else {
                continue;
            };
            match source.window.deliver(record.offset) {
                Ok(token) => return Ok(GroupRecord { record, token }),
                // The source moved; its next owner resumes at the confirmed cursor.
                Err(ProgressError::Fenced | ProgressError::Closed) => {
                    let number = source.number;
                    self.revoke(number);
                }
                Err(error) => {
                    self.fail();
                    return Err(error.into());
                }
            }
        }
    }

    /// Submit one processed record. Confirmation is cumulative per source; a
    /// source that moved to another member rejects late acknowledgments.
    pub fn acknowledge(
        &mut self,
        token: ProcessingToken,
    ) -> Result<PendingProgress, ProgressError> {
        if self.view.has_changed().unwrap_or(true)
            && self.generation != self.view.borrow().generation
        {
            return Err(ProgressError::Fenced);
        }
        let identity = token.identity();
        if self.group != Some(identity.group) {
            return Err(ProgressError::Fenced);
        }
        let source = self
            .sources
            .values_mut()
            .chain(
                self.draining
                    .iter_mut()
                    .map(|draining| &mut draining.source),
            )
            .find(|source| {
                source.partition == identity.partition && source.epoch == identity.assignment_epoch
            })
            .ok_or(ProgressError::Fenced)?;
        let pending = source.window.submit(token)?;
        Ok(pending)
    }

    /// Stop delivery, let submitted acknowledgments confirm within the drain
    /// bound, then leave the group so its sources move without a timeout.
    pub async fn close(mut self) -> Result<(), GroupReaderError> {
        let numbers: Vec<u32> = self.sources.keys().copied().collect();
        for number in numbers {
            self.revoke(number);
        }
        // Nobody holds the reader to acknowledge the rest.
        for draining in &mut self.draining {
            draining.source.window.finish();
        }
        loop {
            let seen = self.activity.generation();
            self.drain();
            self.publish_sources();
            if self.draining.is_empty() {
                break;
            }
            self.activity.changed_after(seen).await;
        }
        self.leave.close();
        if let Some(membership) = self.membership.take() {
            let _ = membership.await;
        }
        self.failed = true;
        self.reader.close().await?;
        Ok(())
    }

    fn fail(&mut self) {
        self.failed = true;
        let numbers: Vec<u32> = self.sources.keys().copied().collect();
        for number in numbers {
            self.reader.detach(number);
        }
        for mut source in std::mem::take(&mut self.sources).into_values() {
            source.window.close(ProgressError::Closed);
        }
        for mut draining in std::mem::take(&mut self.draining) {
            draining.source.window.close(ProgressError::Closed);
        }
        self.leave.close();
    }
}

impl Drop for GroupReader {
    fn drop(&mut self) {
        // Windows close with their sources; the owner leaves cooperatively.
        self.leave.close();
    }
}
