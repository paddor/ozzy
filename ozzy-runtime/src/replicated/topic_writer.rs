//! One topic writer over shared broker links and partition-local SDK state.

use super::{
    PendingRecord, RecordInput, RecordReceipt, RetryPolicy, Writer, WriterConfig, WriterError,
};
use ozzy_proto::PartitionIncarnation;

mod identity;
mod shared;
pub use identity::ProducerIdentity;
pub use shared::{
    SharedTopicPendingRecord, SharedTopicReceipt, SharedTopicWriter, SharedTopicWriterConfig,
};
mod state;
use state::Partitions;

#[derive(Debug, Clone, Copy)]
enum TopicSelection<'a> {
    Key(&'a [u8]),
    Keyless,
    Partition(u32),
}

/// Topic routing or underlying partition-writer failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TopicWriterError {
    /// Invalid topic metadata or writer bounds.
    #[error("invalid topic writer configuration")]
    Configuration,
    /// The numeric partition does not exist. No record was admitted.
    #[error("unknown topic partition {partition}")]
    UnknownPartition {
        /// Numeric partition requested by the caller.
        partition: u32,
    },
    /// Shared broker metadata or control failure.
    #[error(transparent)]
    Broker(#[from] super::BrokerLinkError),
    /// A partition writer could not be opened or cloned.
    #[error(transparent)]
    Writer(#[from] WriterError),
    /// A send failed after its partition was chosen. Its record was not
    /// admitted, but records admitted before it may still have been stored.
    /// See [`SharedTopicWriter::send`] for which causes end the writer.
    #[error("topic partition {partition:?}: {source}")]
    Send {
        /// The chosen partition: its persistent identity, not its number.
        partition: PartitionIncarnation,
        /// Why this partition's writer did not admit the record.
        #[source]
        source: WriterError,
    },
}

impl TopicWriterError {
    /// The error for one more observer.
    fn duplicate(&self) -> Self {
        match self {
            Self::Configuration => Self::Configuration,
            Self::UnknownPartition { partition } => Self::UnknownPartition {
                partition: *partition,
            },
            Self::Broker(error) => Self::Broker(error.duplicate()),
            Self::Writer(error) => Self::Writer(error.clone()),
            Self::Send { partition, source } => Self::Send {
                partition: *partition,
                source: source.clone(),
            },
        }
    }
}

struct Partition {
    number: u32,
    target: PartitionIncarnation,
    writer: Writer,
}

impl Partition {
    /// The partition with one more producer handle.
    fn try_clone(&self) -> Result<Self, TopicWriterError> {
        Ok(Self {
            number: self.number,
            target: self.target,
            writer: self.writer.try_clone()?,
        })
    }
}

fn keyed_index(key: &[u8], seed: u64, partitions: usize) -> usize {
    (xxhash_rust::xxh3::xxh3_64_with_seed(key, seed) % partitions as u64) as usize
}
