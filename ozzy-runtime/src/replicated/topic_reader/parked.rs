//! Records a reader took while it waited for its subscriptions.

use super::TopicRecord;

/// Records that arrived while [`super::TopicReader::subscribed`] waited,
/// in arrival order. At most one per partition and subscription.
#[derive(Default)]
pub(super) struct Parked(Vec<TopicRecord>);

impl Parked {
    pub(super) fn push(&mut self, record: TopicRecord) {
        self.0.push(record);
    }

    /// The first parked record of a partition the gate admits.
    pub(super) fn take(&mut self, gate: impl Fn(u32) -> bool) -> Option<TopicRecord> {
        let index = self.0.iter().position(|record| gate(record.partition))?;
        Some(self.0.remove(index))
    }

    /// The offset of partition `number`'s first parked record.
    pub(super) fn first(&self, number: u32) -> Option<u64> {
        let records = self.0.iter().filter(|record| record.partition == number);
        records.map(|record| record.offset.get()).min()
    }
}
