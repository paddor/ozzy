use std::fmt;

use uuid::Uuid;

/// A UUIDv7 from this thread's counter context. `Uuid::now_v7` shares one
/// process-wide `Mutex<ContextV7>`, which producer threads contend on. IDs
/// stay time-ordered per thread, and each still carries fresh random bits.
fn now_v7() -> Uuid {
    thread_local! {
        static CONTEXT: uuid::ContextV7 = const { uuid::ContextV7::new() };
    }
    CONTEXT.with(|context| Uuid::new_v7(uuid::Timestamp::now(context)))
}

macro_rules! uuid_id {
    ($name:ident) => {
        #[doc = concat!("A 128-bit Ozzy ", stringify!($name), ".")]
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Uuid);

        impl $name {
            /// Generate a time-ordered UUIDv7 identifier.
            pub fn new() -> Self {
                Self(now_v7())
            }

            /// Construct an identifier from its 16-byte representation.
            pub const fn from_bytes(bytes: [u8; 16]) -> Self {
                Self(Uuid::from_bytes(bytes))
            }

            /// Return the identifier bytes.
            pub const fn as_bytes(&self) -> &[u8; 16] {
                self.0.as_bytes()
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_tuple(stringify!($name)).field(&self.0).finish()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

uuid_id!(NodeId);
uuid_id!(GroupId);
uuid_id!(TopicId);
uuid_id!(VolumeId);
uuid_id!(StoreId);
uuid_id!(CheckpointId);
uuid_id!(PartitionIncarnation);
uuid_id!(ProducerId);
uuid_id!(SubscriptionId);
uuid_id!(ConsumerGroupId);
uuid_id!(ConsumerMemberId);
uuid_id!(MessageId);
uuid_id!(RequestId);
uuid_id!(LinkSessionId);
uuid_id!(OperationId);

/// A partition-local record offset.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Offset(u64);

impl Offset {
    /// The first offset in a partition.
    pub const ZERO: Self = Self(0);

    /// Construct an offset.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Return the raw offset value.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Return the next offset, if the partition has not exhausted `u64`.
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A topic-local partition number, independent of writer identity.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionId(u32);

impl PartitionId {
    /// The first topic partition.
    pub const ZERO: Self = Self(0);

    /// Construct a partition ID.
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    /// Return the raw partition number.
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Monotonic fencing epoch for one partition owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnerEpoch(u64);

impl OwnerEpoch {
    /// Initial epoch for a newly created partition.
    pub const INITIAL: Self = Self(1);

    /// Construct an owner epoch.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Return the raw epoch value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Monotonic fencing epoch for one producer session on a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProducerEpoch(u64);

impl ProducerEpoch {
    /// Initial epoch for a newly created producer session.
    pub const INITIAL: Self = Self(1);

    /// Construct a producer epoch.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Return the raw epoch value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Contiguous producer-assigned sequence within one partition and epoch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProducerSequence(u64);

impl ProducerSequence {
    /// First sequence in a producer epoch.
    pub const ZERO: Self = Self(0);

    /// Construct a producer sequence.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Return the raw sequence value.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Return the next sequence, if it has not exhausted `u64`.
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_v7_ordered_per_thread_and_distinct_across_threads() {
        let ids: Vec<Vec<MessageId>> = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| (0..4096).map(|_| MessageId::new()).collect::<Vec<_>>()))
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        let mut all = std::collections::BTreeSet::new();
        for thread in &ids {
            assert!(thread.windows(2).all(|pair| pair[0] < pair[1]));
            assert!(thread.iter().all(|id| id.0.get_version_num() == 7));
            all.extend(thread.iter().copied());
        }
        assert_eq!(all.len(), 4 * 4096);
    }
}
