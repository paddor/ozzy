//! The delay partition of a journal: its limits and the index of its held
//! records.

use super::{HELD_ACTIVE, HELD_WINDOW, Held, Indexes};
use crate::replica_journal::owned::{DelayLimits, JournalError};
use crate::replica_journal::{AppendAdmissionError, append::RetainedAppend};
use ozzy_core::state::{CanonicalImages, CanonicalState, DelayState, PendingSchedule};
use ozzy_journal::operation::{OperationLimits, ReleaseKey};
use ozzy_journal_segment::{
    GroupJournal, IndexBuildLimits, JournalIdentityIndex, JournalIndexBoundary, SegmentReference,
};
use ozzy_proto::{OwnerEpoch, PartitionIncarnation};
use std::collections::HashSet;

type Images = CanonicalImages<JournalIdentityIndex>;

/// Scheduled records that are not released yet, and how many of them the
/// partition and its copies may hold.
#[derive(Debug)]
pub(in crate::replica_journal::owned) struct Delayed {
    /// Without them only the bounds of the held rows in memory apply, at their
    /// defaults.
    limits: Option<DelayLimits>,
    /// `None` while the log has no delay partition.
    held: Option<Held>,
}

/// The records that one release may take.
#[derive(Debug)]
pub(in crate::replica_journal::owned) struct Due {
    pub(in crate::replica_journal::owned) partition: PartitionIncarnation,
    pub(in crate::replica_journal::owned) owner_epoch: OwnerEpoch,
    pub(in crate::replica_journal::owned) entries: Vec<(ReleaseKey, PendingSchedule)>,
}

/// What bounds one release.
#[derive(Debug, Clone, Copy)]
pub(in crate::replica_journal::owned) struct ReleaseBounds {
    pub(in crate::replica_journal::owned) records: usize,
    /// Encoded bytes of the records. The first one is taken anyway.
    pub(in crate::replica_journal::owned) bytes: usize,
    /// Operations that the records come from.
    pub(in crate::replica_journal::owned) sources: usize,
    /// Bytes of these operations to read from storage. The first operation is
    /// taken anyway.
    pub(in crate::replica_journal::owned) source_bytes: u64,
}

/// The one partition of `state` with delay, if it has one.
fn delay_partition(state: &CanonicalState) -> Option<(PartitionIncarnation, &DelayState)> {
    state
        .partitions()
        .find_map(|(partition, state)| Some((partition, state.delay.as_ref()?)))
}

impl Delayed {
    pub(in crate::replica_journal::owned) fn new(limits: Option<DelayLimits>) -> Self {
        Self { limits, held: None }
    }

    #[cfg(test)]
    pub(in crate::replica_journal::owned) fn limits(&self) -> Option<DelayLimits> {
        self.limits
    }

    pub(in crate::replica_journal::owned) fn held(&self) -> Option<&Held> {
        self.held.as_ref()
    }

    pub(in crate::replica_journal::owned) fn held_mut(&mut self) -> Option<&mut Held> {
        self.held.as_mut()
    }

    /// The held index, for what only a delay partition does.
    pub(in crate::replica_journal::owned) fn required(&self) -> Result<&Held, JournalError> {
        self.held.as_ref().ok_or(JournalError::AppendMismatch)
    }

    /// Take the held index out, for a copy that stops serving its log.
    pub(in crate::replica_journal::owned) fn take(&mut self) -> Option<Held> {
        self.held.take()
    }

    /// Put back what [`Self::take`] gave, for a copy that serves the same log
    /// with these `images` again.
    pub(in crate::replica_journal::owned) fn put(
        &mut self,
        held: Option<Held>,
        images: Option<&Images>,
    ) -> Result<(), JournalError> {
        self.held = held;
        self.check(images)
    }

    /// Drop the indexes that releases and loads reuse: they pin the segments
    /// they were built from, which a cleanup may free. The next release that
    /// needs one builds it again.
    pub(in crate::replica_journal::owned) fn drop_indexes(&mut self) {
        if let Some(held) = &mut self.held {
            held.indexes = Indexes::default();
        }
    }

    fn window(&self) -> usize {
        self.limits.map_or(HELD_WINDOW, |limits| limits.window)
    }

    /// Refuse `records` more scheduled ones than the partition may hold. More
    /// than its limit never fit; fewer wait for releases.
    pub(in crate::replica_journal::owned) fn check_room(
        &self,
        delay: &DelayState,
        records: u64,
    ) -> Result<(), AppendAdmissionError> {
        let Some(limits) = self.limits else {
            return Ok(());
        };
        if records > limits.max_entries {
            return Err(AppendAdmissionError::ScheduleTooLarge);
        }
        let held = delay.held_records().checked_add(records);
        if held.is_none_or(|held| held > limits.max_entries) {
            return Err(AppendAdmissionError::ScheduleCapacity);
        }
        Ok(())
    }

    /// Rebuild the held index from indexes and the active segment of
    /// `journal`, whose accepted operations are all written.
    pub(in crate::replica_journal::owned) async fn restore(
        &mut self,
        images: &Images,
        journal: &mut GroupJournal,
        limits: IndexBuildLimits,
    ) -> Result<(), JournalError> {
        let Some((partition, delay)) = delay_partition(images.speculative()) else {
            self.held = None;
            return Ok(());
        };
        let snapshot = journal
            .build_index_snapshot(JournalIndexBoundary::Accepted, limits)
            .await?;
        let floors = (delay.released(), delay.carried());
        self.held = Some(Held::restore(partition, self.window(), floors, &snapshot).await?);
        self.check(Some(images))
    }

    /// Install an admitted group's schedules and releases. A delay partition
    /// that it creates starts with no held records.
    pub(in crate::replica_journal::owned) fn admit(
        &mut self,
        append: &RetainedAppend,
        images: &Images,
        references: &[SegmentReference],
        limits: OperationLimits,
    ) -> Result<(), JournalError> {
        if self.held.is_none() {
            let Some((partition, _)) = delay_partition(images.speculative()) else {
                return Ok(());
            };
            self.held = Some(Held::new(partition, self.window(), references));
        }
        if let Some(held) = &mut self.held {
            held.admit(append.operations(), limits)?;
            held.observe(references);
        }
        self.check(Some(images))
    }

    /// Whether to roll before writing operations from `next` on, to bound the
    /// held rows in memory.
    pub(in crate::replica_journal::owned) fn crowded(&self, next: u64) -> bool {
        let active = self.limits.map_or(HELD_ACTIVE, |limits| limits.active);
        matches!(&self.held, Some(held) if held.crowded(next, active))
    }

    /// First operation of the oldest segment with a record that the last
    /// release and carry of `committed` left, for retention.
    pub(in crate::replica_journal::owned) fn first_operation(
        &self,
        committed: &CanonicalState,
    ) -> Result<Option<u64>, JournalError> {
        let Some((_, delay)) = delay_partition(committed) else {
            return Ok(None);
        };
        Ok(self
            .required()?
            .held_operation(delay.released(), delay.carried()))
    }

    /// Release key millis of the earliest held record, if its `Schedule` is
    /// committed. Later records wait for it, since a release is a prefix.
    pub(in crate::replica_journal::owned) fn next_due(&self, committed: u64) -> Option<u64> {
        self.held.as_ref()?.next(committed)
    }

    /// The due prefix of committed held records within `bounds`. `None` if
    /// nothing is due.
    pub(in crate::replica_journal::owned) fn due(
        &self,
        images: &Images,
        now_millis: u64,
        bounds: ReleaseBounds,
    ) -> Result<Option<Due>, JournalError> {
        let Some(held) = &self.held else {
            return Ok(None);
        };
        let committed = images.committed().revision();
        let partition = held.partition();
        let state = images
            .speculative()
            .partition(partition)
            .ok_or(JournalError::AppendMismatch)?;
        let mut entries = Vec::new();
        let mut sources = HashSet::<u64>::new();
        let (mut bytes, mut source_bytes) = (0_usize, 0_u64);
        let due = held
            .prefix()
            .take_while(|(key, _)| key.millis <= now_millis);
        for (key, pending) in due {
            let total = bytes.saturating_add(pending.bytes as usize);
            if pending.operation > committed
                || entries.len() == bounds.records
                || (total > bounds.bytes && !entries.is_empty())
            {
                break;
            }
            if !sources.contains(&pending.operation) {
                let read = source_bytes + held.source_bytes(pending.operation);
                if sources.len() == bounds.sources
                    || (read > bounds.source_bytes && !entries.is_empty())
                {
                    break;
                }
                sources.insert(pending.operation);
                source_bytes = read;
            }
            bytes = total;
            entries.push((key, *pending));
        }
        Ok((!entries.is_empty()).then_some(Due {
            partition,
            owner_epoch: state.owner_epoch,
            entries,
        }))
    }

    /// Debug builds compare the held index with the canonical cursor and held
    /// totals.
    #[cfg_attr(
        not(debug_assertions),
        expect(clippy::unused_self, clippy::unnecessary_wraps)
    )]
    pub(in crate::replica_journal::owned) fn check(
        &self,
        images: Option<&Images>,
    ) -> Result<(), JournalError> {
        #[cfg(debug_assertions)]
        if let Some(held) = &self.held {
            let delay = images
                .ok_or(JournalError::AppendMismatch)?
                .speculative()
                .partition(held.partition())
                .and_then(|state| state.delay.as_ref())
                .ok_or(JournalError::AppendMismatch)?;
            assert!(held.matches(delay), "held index diverged: {held:?}");
        }
        #[cfg(not(debug_assertions))]
        let _ = images;
        Ok(())
    }

    /// Sealed held records loaded now.
    #[cfg(test)]
    pub(in crate::replica_journal::owned) fn loaded_rows(&self) -> usize {
        self.held.as_ref().map_or(0, Held::loaded_rows)
    }

    /// Held rows in memory, loaded or of the active segment on.
    #[cfg(test)]
    pub(in crate::replica_journal::owned) fn rows(&self) -> usize {
        let Some(held) = &self.held else { return 0 };
        held.recent.len() + held.sealed.len()
    }
}
