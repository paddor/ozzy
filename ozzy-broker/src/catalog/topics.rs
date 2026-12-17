//! What the catalog entries applied so far make of the runtime topics. It
//! follows from the entries alone, never from what this broker holds, so
//! every broker decides each entry alike.

use crate::logs::{CreateError, DeleteError};
use ozzy_config::{RecordedTopic, TopicClass};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// A topic some entry created and no entry deleted.
#[derive(Debug)]
struct Held {
    topic: RecordedTopic,
    segment_bytes: Option<u64>,
}

/// The live topics the applied entries made, and the IDs of those they
/// deleted.
#[derive(Debug)]
pub(super) struct Topics {
    class: TopicClass,
    live: BTreeMap<Uuid, Held>,
    /// A deleted ID never comes back.
    deleted: BTreeSet<Uuid>,
}

impl Topics {
    pub(super) fn new(class: TopicClass) -> Self {
        Self {
            class,
            live: BTreeMap::new(),
            deleted: BTreeSet::new(),
        }
    }

    /// Whether topic `id` lives.
    pub(super) fn lives(&self, id: Uuid) -> bool {
        self.live.contains_key(&id)
    }

    /// Every live topic with the segment size its entry named.
    pub(super) fn live(&self) -> impl Iterator<Item = (&RecordedTopic, Option<u64>)> {
        self.live
            .values()
            .map(|held| (&held.topic, held.segment_bytes))
    }

    /// Apply the creation of `topic`, which every broker found `valid` or
    /// refused alike. `Ok` for a new topic and for one that lives with the
    /// same spec: the broker then makes sure it holds its copy.
    pub(super) fn create(
        &mut self,
        topic: &RecordedTopic,
        segment_bytes: Option<u64>,
        valid: Result<(), CreateError>,
    ) -> Result<(), CreateError> {
        if topic.name.starts_with('_') || topic.number != 0 {
            return Err(CreateError::Invalid("not a topic a client may create"));
        }
        if self.deleted.contains(&topic.id) {
            return Err(CreateError::Deleted);
        }
        if let Some(held) = self.live.get(&topic.id) {
            let same = (&held.topic, held.segment_bytes) == (topic, segment_bytes);
            return if same {
                Ok(())
            } else {
                Err(CreateError::Exists)
            };
        }
        valid?;
        let live = || self.live.values();
        if live().any(|held| held.topic.name == topic.name) {
            return Err(CreateError::Exists);
        }
        let partitions: u64 = live().map(|held| u64::from(held.topic.partitions)).sum();
        if self.live.len() >= self.class.max_topics
            || partitions + u64::from(topic.partitions) > self.class.max_partitions as u64
        {
            return Err(CreateError::Full);
        }
        let held = Held {
            topic: topic.clone(),
            segment_bytes,
        };
        self.live.insert(topic.id, held);
        Ok(())
    }

    /// Apply the deletion of topic `id`. `Ok` also for a topic deleted
    /// before: the broker then makes sure its copy is gone.
    pub(super) fn delete(&mut self, id: Uuid) -> Result<(), DeleteError> {
        if self.live.remove(&id).is_some() || self.deleted.contains(&id) {
            self.deleted.insert(id);
            return Ok(());
        }
        Err(DeleteError::Unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn class() -> TopicClass {
        TopicClass {
            max_topics: 2,
            max_partitions: 5,
            segment_bytes: 1 << 20,
            max_append_bytes: 64 * 1024,
            deduplication: None,
        }
    }

    fn topic(id: u8, name: &str, partitions: u32) -> RecordedTopic {
        RecordedTopic {
            id: Uuid::from_bytes([id; 16]),
            name: name.to_owned(),
            partitions,
            number: 0,
            partitioner_seed: 7,
            producer_idle_secs: 60,
            retention: ozzy_config::TopicRetention::default(),
            deduplication: None,
            delay: None,
        }
    }

    #[test]
    fn entries_decide_by_what_earlier_entries_made() {
        let mut topics = Topics::new(class());
        let orders = topic(1, "orders", 3);
        assert_eq!(topics.create(&orders, None, Ok(())), Ok(()));
        // The same request again is the same topic.
        assert_eq!(topics.create(&orders, None, Ok(())), Ok(()));
        assert_eq!(
            topics.create(&orders, Some(1 << 21), Ok(())),
            Err(CreateError::Exists)
        );
        assert_eq!(
            topics.create(&topic(1, "orders", 2), None, Ok(())),
            Err(CreateError::Exists)
        );
        // Its name is taken, and three more partitions do not fit.
        assert_eq!(
            topics.create(&topic(2, "orders", 1), None, Ok(())),
            Err(CreateError::Exists)
        );
        assert_eq!(
            topics.create(&topic(2, "events", 3), None, Ok(())),
            Err(CreateError::Full)
        );
        let invalid = Err(CreateError::Invalid("policy"));
        assert_eq!(
            topics.create(&topic(2, "events", 1), None, invalid.clone()),
            invalid
        );
        assert_eq!(topics.create(&topic(2, "events", 2), None, Ok(())), Ok(()));
        assert_eq!(
            topics.create(&topic(3, "third", 1), None, Ok(())),
            Err(CreateError::Full)
        );

        assert_eq!(topics.delete(orders.id), Ok(()));
        assert_eq!(topics.delete(orders.id), Ok(()));
        assert_eq!(
            topics.delete(Uuid::from_bytes([9; 16])),
            Err(DeleteError::Unknown)
        );
        // A deleted ID never comes back; its name and room are free.
        assert_eq!(
            topics.create(&orders, None, Ok(())),
            Err(CreateError::Deleted)
        );
        assert_eq!(topics.create(&topic(4, "orders", 3), None, Ok(())), Ok(()));
    }

    #[test]
    fn a_client_creates_no_topic_the_brokers_keep_for_themselves() {
        let mut topics = Topics::new(class());
        let catalog = topic(1, ozzy_config::CATALOG_TOPIC, 1);
        assert!(matches!(
            topics.create(&catalog, None, Ok(())),
            Err(CreateError::Invalid(_))
        ));
        let second = RecordedTopic {
            number: 1,
            ..topic(1, "orders", 2)
        };
        assert!(matches!(
            topics.create(&second, None, Ok(())),
            Err(CreateError::Invalid(_))
        ));
    }
}
