//! What the catalog entries applied so far make of the runtime topics. It
//! follows from the entries alone, never from what this broker holds, so
//! every broker decides each entry alike.

use crate::logs::{CreateError, DeleteError, HeldTopic, RetentionError};
use ozzy_config::{RetentionChange, TopicClass};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};
use uuid::Uuid;

/// The live topics the applied entries made, and the IDs of those they
/// deleted.
#[derive(Debug)]
pub(super) struct Topics {
    class: TopicClass,
    live: BTreeMap<Uuid, HeldTopic>,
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

    /// Every live topic.
    pub(super) fn live(&self) -> impl Iterator<Item = &HeldTopic> {
        self.live.values()
    }

    /// Apply the creation of `held`, which every broker found `valid` or
    /// refused alike. Returns a new topic, or the one that lives with the same
    /// spec: the broker then makes sure it holds its copy.
    pub(super) fn create(
        &mut self,
        held: &HeldTopic,
        valid: Result<(), CreateError>,
    ) -> Result<HeldTopic, CreateError> {
        let topic = &held.topic;
        if topic.name.starts_with('_') || topic.number != 0 || topic.retention_revision.get() != 1 {
            return Err(CreateError::Invalid(
                "not a topic a client may create".into(),
            ));
        }
        if self.deleted.contains(&topic.id) {
            return Err(CreateError::Deleted);
        }
        if let Some(known) = self.live.get(&topic.id) {
            return if known.same_spec(held) {
                Ok(known.clone())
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
        self.live.insert(topic.id, held.clone());
        Ok(held.clone())
    }

    /// Topic `id` as the entry at `offset` makes it, with its retention
    /// changed by `retention`. The entry that created it came before, so the
    /// number the offset gives them is above that of any earlier targets.
    pub(super) fn with_retention(
        &self,
        id: Uuid,
        retention: RetentionChange,
        offset: u64,
    ) -> Result<HeldTopic, RetentionError> {
        let mut held = self.live.get(&id).cloned().ok_or(RetentionError::Unknown)?;
        held.topic.retention = retention.of(held.topic.retention);
        held.topic.retention_revision = NonZeroU64::MIN.saturating_add(offset);
        Ok(held)
    }

    /// Replace a live topic with `held`, the same topic changed.
    pub(super) fn change(&mut self, held: HeldTopic) {
        self.live.insert(held.topic.id, held);
    }

    /// Apply the deletion of topic `id`, and tell whether it was live. `Ok`
    /// also for a topic deleted before: the broker then makes sure its copy is
    /// gone.
    pub(super) fn delete(&mut self, id: Uuid) -> Result<bool, DeleteError> {
        let live = self.live.remove(&id).is_some();
        if live {
            self.deleted.insert(id);
        } else if !self.deleted.contains(&id) {
            return Err(DeleteError::Unknown);
        }
        Ok(live)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_config::{RecordedTopic, TopicRetention};

    fn class() -> TopicClass {
        TopicClass {
            max_topics: 2,
            max_partitions: 5,
            segment_bytes: 1 << 20,
            max_append_bytes: 64 * 1024,
            deduplication: None,
        }
    }

    fn topic(id: u8, name: &str, partitions: u32) -> HeldTopic {
        let topic = RecordedTopic {
            id: Uuid::from_bytes([id; 16]),
            name: name.to_owned(),
            partitions,
            number: 0,
            partitioner_seed: 7,
            producer_idle_secs: 60,
            retention: TopicRetention::default(),
            retention_revision: NonZeroU64::MIN,
            deduplication: None,
            delay: None,
        };
        HeldTopic {
            topic,
            segment_bytes: None,
            single: false,
        }
    }

    /// A broker creates again what a single one made before its expansion.
    #[test]
    fn a_topic_stays_as_it_was_first_created() {
        let mut topics = Topics::new(class());
        let first = HeldTopic {
            single: true,
            ..topic(1, "orders", 3)
        };
        assert_eq!(topics.create(&first, Ok(())), Ok(first.clone()));
        let again = topic(1, "orders", 3);
        assert_eq!(topics.create(&again, Ok(())), Ok(first));
    }

    #[test]
    fn entries_decide_by_what_earlier_entries_made() {
        let mut topics = Topics::new(class());
        let orders = topic(1, "orders", 3);
        let larger = HeldTopic {
            segment_bytes: Some(1 << 21),
            ..orders.clone()
        };
        assert_eq!(topics.create(&orders, Ok(())), Ok(orders.clone()));
        // The same request again is the same topic.
        assert_eq!(topics.create(&orders, Ok(())), Ok(orders.clone()));
        assert_eq!(topics.create(&larger, Ok(())), Err(CreateError::Exists));
        assert_eq!(
            topics.create(&topic(1, "orders", 2), Ok(())),
            Err(CreateError::Exists)
        );
        // Its name is taken, and three more partitions do not fit.
        assert_eq!(
            topics.create(&topic(2, "orders", 1), Ok(())),
            Err(CreateError::Exists)
        );
        assert_eq!(
            topics.create(&topic(2, "events", 3), Ok(())),
            Err(CreateError::Full)
        );
        let invalid = Err(CreateError::Invalid("policy".into()));
        assert_eq!(
            topics.create(&topic(2, "events", 1), invalid.clone()),
            invalid.map(|()| orders.clone())
        );
        assert_eq!(
            topics.create(&topic(2, "events", 2), Ok(())),
            Ok(topic(2, "events", 2))
        );
        assert_eq!(
            topics.create(&topic(3, "third", 1), Ok(())),
            Err(CreateError::Full)
        );

        assert_eq!(topics.delete(orders.topic.id), Ok(true));
        assert_eq!(topics.delete(orders.topic.id), Ok(false));
        assert_eq!(
            topics.delete(Uuid::from_bytes([9; 16])),
            Err(DeleteError::Unknown)
        );
        // A deleted ID never comes back; its name and room are free.
        assert_eq!(topics.create(&orders, Ok(())), Err(CreateError::Deleted));
        assert_eq!(
            topics.create(&topic(4, "orders", 3), Ok(())),
            Ok(topic(4, "orders", 3))
        );
    }

    #[test]
    fn a_client_creates_no_topic_the_brokers_keep_for_themselves() {
        let mut topics = Topics::new(class());
        let catalog = topic(1, ozzy_config::CATALOG_TOPIC, 1);
        assert!(matches!(
            topics.create(&catalog, Ok(())),
            Err(CreateError::Invalid(_))
        ));
        let mut second = topic(1, "orders", 2);
        second.topic.number = 1;
        assert!(matches!(
            topics.create(&second, Ok(())),
            Err(CreateError::Invalid(_))
        ));
    }

    #[test]
    fn a_change_numbers_the_retention_of_the_topic_it_names() {
        let mut topics = Topics::new(class());
        let orders = topic(1, "orders", 2);
        assert_eq!(topics.create(&orders, Ok(())), Ok(orders.clone()));
        let day = TopicRetention {
            max_age_secs: Some(86_400),
            max_bytes: None,
        };
        let changed = topics.with_retention(orders.topic.id, day.into(), 7);
        let changed = changed.unwrap();
        assert_eq!(changed.topic.retention, day);
        assert_eq!(changed.topic.retention_revision.get(), 8);
        assert!(changed.topic.same_topic(&orders.topic));
        // Nothing changes until the broker found the targets valid.
        assert_eq!(topics.live().next(), Some(&orders));
        topics.change(changed.clone());
        assert_eq!(topics.live().next(), Some(&changed));
        // A creation that arrives again is not the topic as it is now, and
        // none may claim a later number.
        assert_eq!(topics.create(&orders, Ok(())), Err(CreateError::Exists));
        assert!(matches!(
            topics.create(&changed, Ok(())),
            Err(CreateError::Invalid(_))
        ));
        assert_eq!(topics.delete(orders.topic.id), Ok(true));
        assert_eq!(
            topics.with_retention(orders.topic.id, day.into(), 9),
            Err(RetentionError::Unknown)
        );
    }
}
