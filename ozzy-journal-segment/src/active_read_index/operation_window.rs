//! A range of operations cut from a loaded read index, for lookups by number
//! after a cold load of an index too large to keep whole.

use super::{ActiveReadIndex, ActiveReadRun, HashMap};
use crate::OperationLocation;
use ozzy_proto::PartitionIncarnation;

/// The selectors of operations `first..=through` of one index: every run and
/// recordless operation numbered in that range, and nothing else. Record
/// reads need runs outside it, so it serves lookups by number only.
#[derive(Debug)]
pub(crate) struct OperationWindow {
    pub(crate) index: ActiveReadIndex,
    pub(crate) first: u64,
    pub(crate) through: u64,
}

/// One partition's runs and the window's part of them, `start..end`.
struct Cursor<'a> {
    partition: PartitionIncarnation,
    runs: &'a [ActiveReadRun],
    start: usize,
    end: usize,
}

impl Cursor<'_> {
    /// How many runs past the window name operation `number`.
    fn runs_of(&self, number: u64) -> usize {
        self.runs[self.end..]
            .iter()
            .take_while(|run| run.operation.op_number == number)
            .count()
    }
}

/// The window so far: each partition's runs and the recordless operations
/// it takes, and the bytes left for more.
struct Walk<'a> {
    cursors: Vec<Cursor<'a>>,
    recordless: &'a [OperationLocation],
    start: usize,
    end: usize,
    room: usize,
}

impl<'a> Walk<'a> {
    fn new(index: &'a ActiveReadIndex, first: u64, room: usize) -> Self {
        let cursors = index
            .partitions
            .iter()
            .map(|(partition, runs)| {
                let start = runs.partition_point(|run| run.operation.op_number < first);
                Cursor {
                    partition: *partition,
                    runs,
                    start,
                    end: start,
                }
            })
            .collect();
        let start = index
            .recordless
            .partition_point(|location| location.op_number < first);
        Self {
            cursors,
            recordless: &index.recordless,
            start,
            end: start,
            room,
        }
    }

    /// Take the selectors of operation `number`, the one after the window,
    /// if they fit.
    fn take(&mut self, number: u64) -> bool {
        let unnamed = self
            .recordless
            .get(self.end)
            .is_some_and(|location| location.op_number == number);
        let cost = self
            .cursors
            .iter()
            .map(|cursor| cursor.runs_of(number) * size_of::<ActiveReadRun>())
            .sum::<usize>()
            + usize::from(unnamed) * size_of::<OperationLocation>();
        let Some(room) = self.room.checked_sub(cost) else {
            return false;
        };
        self.room = room;
        for cursor in &mut self.cursors {
            cursor.end += cursor.runs_of(number);
        }
        self.end += usize::from(unnamed);
        true
    }

    /// The taken selectors as an index of `source`, with exact capacities.
    fn into_index(self, source: crate::IndexSource) -> ActiveReadIndex {
        let partitions: HashMap<_, _> = self
            .cursors
            .into_iter()
            .filter(|cursor| cursor.end > cursor.start)
            .map(|cursor| {
                (
                    cursor.partition,
                    cursor.runs[cursor.start..cursor.end].to_vec(),
                )
            })
            .collect();
        ActiveReadIndex {
            source,
            records: partitions
                .values()
                .flatten()
                .map(|run| run.records as usize)
                .sum(),
            partitions,
            recordless: self.recordless[self.start..self.end].to_vec(),
            operations: 0,
            locations: 0,
        }
    }
}

impl OperationWindow {
    /// The window of `index` from operation `first`, within `max_bytes` of
    /// `retained_bytes`. `None` when `index` lacks `first` or its selectors
    /// alone do not fit.
    pub(crate) fn cut(index: &ActiveReadIndex, first: u64, max_bytes: usize) -> Option<Self> {
        index.operation(first)?;
        // A window holds at most the partitions of `index`, so its map is
        // no larger.
        let bucket = size_of::<(PartitionIncarnation, Vec<ActiveReadRun>)>() + 1;
        let fixed = size_of::<ActiveReadIndex>()
            .saturating_add(16)
            .saturating_add(index.partitions.capacity().saturating_mul(2 * bucket));
        let mut walk = Walk::new(index, first, max_bytes.checked_sub(fixed)?);
        let through = (first..=index.source.last_op_number)
            .take_while(|number| walk.take(*number))
            .last()?;
        let window = walk.into_index(index.source);
        debug_assert!(window.retained_bytes() <= max_bytes);
        Some(Self {
            index: window,
            first,
            through,
        })
    }
}
