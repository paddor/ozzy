//! Reader selection: initial positions, partition filters, and checkpoints.

use super::TopicReaderError;
use ozzy_proto::{MessageId, Offset, TopicId};
use std::{collections::BTreeSet, time::Duration};

/// Volatile receive positions. Persist them only after the application has
/// completed its own processing; this is not a consumer-group progress service.
///
/// A reader that starts at [`ReaderStart::Checkpoint`] goes on from here: it
/// does not get records again that the last reader returned, whether or not
/// the application finished them.
///
/// Until the broker accepts a partition's first subscription, its position is
/// 0, unless the reader itself started from a checkpoint. Await
/// [`TopicReader::subscribed`](super::TopicReader::subscribed) before taking
/// the first one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicCheckpoint {
    /// Exact topic incarnation. Recreating a topic invalidates its checkpoints.
    pub topic: TopicId,
    /// First undelivered offset of each subscribed numeric partition.
    pub positions: Vec<(u32, Offset)>,
}

/// Where one partition's subscription began and how far the reader knows
/// its confirmed records go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionPosition {
    /// The offset the current subscription began at: where the reader's
    /// start resolved, for its first subscription.
    pub start: Offset,
    /// The confirmed end the reader knows of: the broker's when the
    /// subscription began, or the end of records received since.
    pub end: Offset,
}

/// Initial history selection. Reconnects use delivered offsets, never repeat a seek.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub enum ReaderStart {
    /// First retained record in each selected partition.
    #[default]
    Earliest,
    /// Current confirmed ends, followed by new records. Each partition's end is
    /// taken when its leader accepts the subscription, which is after
    /// [`TopicReader::open`](super::TopicReader::open) returns.
    Latest,
    /// Application-saved per-partition next offsets. Partitions that the topic
    /// got since are read from their first record. An offset that retention has
    /// passed fails with [`TopicReaderError::RetentionGap`].
    Checkpoint(TopicCheckpoint),
    /// First retained offset whose broker append time is at least Unix milliseconds.
    Timestamp(u64),
    /// Select exactly one partition by application record ID.
    RecordId {
        /// Numeric topic partition.
        partition: u32,
        /// Application record identity, independent of producer retry identity.
        id: MessageId,
        /// Explicit duplicate selection; [`Self::record_id`] requires uniqueness.
        policy: ozzy_proto::reader::IdPolicy,
    },
}

impl ReaderStart {
    /// Select one partition by ID, rejecting multiple retained matches by default.
    pub const fn record_id(partition: u32, id: MessageId) -> Self {
        Self::RecordId {
            partition,
            id,
            policy: ozzy_proto::reader::IdPolicy::RequireUnique,
        }
    }

    /// The wire start of partition `number`.
    pub(super) fn partition_start(&self, number: u32) -> ozzy_proto::reader::Start {
        match self {
            Self::Earliest => ozzy_proto::reader::Start::Earliest,
            Self::Latest => ozzy_proto::reader::Start::Latest,
            Self::Timestamp(timestamp) => ozzy_proto::reader::Start::Timestamp(*timestamp),
            Self::RecordId { id, policy, .. } => ozzy_proto::reader::Start::RecordId {
                id: *id,
                policy: *policy,
            },
            Self::Checkpoint(checkpoint) => {
                let mut positions = checkpoint.positions.iter();
                positions
                    .find(|&&(n, _)| n == number)
                    .map_or(ozzy_proto::reader::Start::Earliest, |(_, next)| {
                        ozzy_proto::reader::Start::Offset(next.get())
                    })
            }
        }
    }
}

/// Topic reader configuration. Default starts at each partition's retained floor.
#[derive(Debug, Clone)]
pub struct TopicReaderConfig {
    /// Initial selector. A checkpoint names every selected partition, except
    /// those that the topic got after it.
    pub start: ReaderStart,
    /// Optional numeric partition filter. Routing remains automatic.
    pub partitions: Option<Vec<u32>>,
    /// How often a partition without a leader asks for one. A partition whose
    /// published records stop checks after 20 of these intervals whether the
    /// last one got lost. Uses the SDK clock. 1 ms to 24 hours; default 100 ms.
    pub refresh: Duration,
}

impl Default for TopicReaderConfig {
    fn default() -> Self {
        Self {
            start: ReaderStart::Earliest,
            partitions: None,
            refresh: Duration::from_millis(100),
        }
    }
}

impl TopicReaderConfig {
    /// Whether to read every partition of the topic, however many it gets.
    pub(super) fn whole(&self) -> bool {
        self.partitions.is_none() && !matches!(self.start, ReaderStart::RecordId { .. })
    }

    /// How many partitions the topic has at least, by the numbers named here.
    pub(super) fn named(&self) -> usize {
        let started = match &self.start {
            ReaderStart::Checkpoint(checkpoint) => &checkpoint.positions[..],
            _ => &[],
        };
        let one = match self.start {
            ReaderStart::RecordId { partition, .. } => Some(partition),
            _ => None,
        };
        let numbers = started.iter().map(|&(number, _)| number);
        let numbers = numbers.chain(one);
        let numbers = numbers.chain(self.partitions.iter().flatten().copied());
        numbers.max().map_or(0, |last| last as usize + 1)
    }

    /// Distinct existing partitions to read: the filter, else the record-ID
    /// partition, else all. A record-ID start reads only its partition, and a
    /// checkpoint must cover exactly these partitions of this topic. Without
    /// a filter, it may lack those that the topic got since its creation.
    pub(super) fn selected(
        &self,
        metadata: &crate::topic_metadata::TopicMetadata,
    ) -> Result<Vec<u32>, TopicReaderError> {
        let selected = self.partitions.clone().unwrap_or_else(|| match self.start {
            ReaderStart::RecordId { partition, .. } => vec![partition],
            _ => (0..metadata.partition_count() as u32).collect(),
        });
        if let ReaderStart::RecordId { partition, .. } = self.start
            && selected != [partition]
        {
            return Err(TopicReaderError::Configuration);
        }
        let unique: BTreeSet<_> = selected.iter().copied().collect();
        if selected.is_empty()
            || unique.len() != selected.len()
            || selected.iter().any(|&n| metadata.partition(n).is_none())
        {
            return Err(TopicReaderError::Configuration);
        }
        if let ReaderStart::Checkpoint(checkpoint) = &self.start {
            let count = checkpoint.positions.len();
            let named: BTreeSet<_> = checkpoint.positions.iter().map(|&(n, _)| n).collect();
            let earlier = self.whole()
                && count >= metadata.first_partition_count()
                && named.iter().copied().eq(0..count as u32);
            if checkpoint.topic != metadata.id()
                || named.len() != count
                || named != unique && !(earlier && named.is_subset(&unique))
            {
                return Err(TopicReaderError::Configuration);
            }
        }
        Ok(selected)
    }
}

pub(super) fn check_refresh(refresh: Duration) -> Result<(), TopicReaderError> {
    if (Duration::from_millis(1)..=Duration::from_hours(24)).contains(&refresh) {
        Ok(())
    } else {
        Err(TopicReaderError::Configuration)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topic_metadata::{TopicMetadata, tests::page};
    use ozzy_proto::{Offset, reader::Start};

    /// A reader of the whole topic goes on after the topic got more partitions,
    /// and reads those from their first record.
    #[test]
    fn a_checkpoint_may_lack_only_partitions_added_after_it() {
        let grown = ozzy_proto::directory::TopicPage {
            coordinators: 2,
            ..page(0, 4)
        };
        let metadata = TopicMetadata::from_pages([grown], 4).unwrap();
        let config = |numbers: &[u32], partitions: Option<Vec<u32>>| TopicReaderConfig {
            start: ReaderStart::Checkpoint(TopicCheckpoint {
                topic: metadata.id(),
                positions: numbers.iter().map(|&n| (n, Offset::new(7))).collect(),
            }),
            partitions,
            ..TopicReaderConfig::default()
        };
        for (numbers, whole) in [
            (&[0, 1, 2, 3][..], true),
            (&[1, 0], true),
            (&[0, 1, 2], true),
            // It was created with two, and none is missing in between.
            (&[0], false),
            (&[0, 1, 3], false),
            (&[0, 1, 1], false),
            (&[0, 1, 2, 3, 4], false),
        ] {
            let selected = config(numbers, None).selected(&metadata);
            assert_eq!(
                selected.ok(),
                whole.then(|| vec![0, 1, 2, 3]),
                "{numbers:?}"
            );
        }
        assert!(config(&[1], Some(vec![1])).selected(&metadata).is_ok());
        assert!(
            config(&[0, 1], Some(vec![0, 1, 2]))
                .selected(&metadata)
                .is_err()
        );

        let start = config(&[0, 1], None).start;
        assert_eq!(start.partition_start(1), Start::Offset(7));
        assert_eq!(start.partition_start(2), Start::Earliest);
    }
}
