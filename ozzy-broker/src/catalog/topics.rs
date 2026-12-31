//! What the catalog entries applied so far make of the runtime topics. It
//! follows from the entries alone, never from what this broker holds, so
//! every broker decides each entry alike.

use crate::logs::{ChangeError, CreateError, DeleteError, HeldTopic};
use ozzy_config::{RetentionChange, TopicRoom};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};
use uuid::Uuid;

/// The live topics the applied entries made, and the IDs of those they
/// deleted.
#[derive(Debug)]
pub(super) struct Topics {
    live: BTreeMap<Uuid, HeldTopic>,
    /// A deleted ID never comes back.
    deleted: BTreeSet<Uuid>,
}

impl Topics {
    pub(super) fn new() -> Self {
        Self {
            live: BTreeMap::new(),
            deleted: BTreeSet::new(),
        }
    }

    /// Every live topic.
    pub(super) fn live(&self) -> impl Iterator<Item = &HeldTopic> {
        self.live.values()
    }

    /// The IDs of every deleted topic.
    pub(super) fn deleted(&self) -> impl Iterator<Item = Uuid> {
        self.deleted.iter().copied()
    }

    /// Apply the creation of `held`, which every broker found `valid` or
    /// refused alike, with the `room` its entry names. Returns a new topic, or the one that lives with the same
    /// spec: the broker then makes sure it holds its copy.
    pub(super) fn create(
        &mut self,
        held: &HeldTopic,
        room: TopicRoom,
        valid: Result<(), CreateError>,
    ) -> Result<HeldTopic, CreateError> {
        let topic = &held.topic;
        if topic.name.starts_with('_')
            || topic.number != 0
            || topic.first_partitions.is_some()
            || topic.retention_revision.get() != 1
        {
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
        if self.live.len() >= room.max_topics
            || self.partitions() + u64::from(topic.partitions) > room.max_partitions as u64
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
    ) -> Result<HeldTopic, ChangeError> {
        let mut held = self.live.get(&id).cloned().ok_or(ChangeError::Unknown)?;
        held.topic.retention = retention.of(held.topic.retention);
        held.topic.retention_revision = NonZeroU64::MIN.saturating_add(offset);
        Ok(held)
    }

    /// Topic `id` with `partitions` partitions, if the `room` the entry names
    /// has those it lacks. The same topic for the count it has. Those that a
    /// `single` broker added start there after an expansion, as the topic does.
    pub(super) fn with_partitions(
        &self,
        id: Uuid,
        partitions: u32,
        single: bool,
        room: TopicRoom,
    ) -> Result<HeldTopic, ChangeError> {
        let mut held = self.live.get(&id).cloned().ok_or(ChangeError::Unknown)?;
        let now = held.topic.partitions;
        if partitions < now {
            let why = format!("the topic has {now} partitions, and no partition ever goes");
            return Err(ChangeError::Invalid(why));
        }
        if partitions > now {
            let added = u64::from(partitions - now);
            if self.partitions() + added > room.max_partitions as u64 {
                return Err(ChangeError::Full);
            }
            held.topic = held.topic.grown(partitions);
            if single {
                held.sourced = partitions;
            }
        }
        Ok(held)
    }

    /// The partitions of every live topic.
    fn partitions(&self) -> u64 {
        let live = self.live.values();
        live.map(|held| u64::from(held.topic.partitions)).sum()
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
    use ozzy_config::{LogSizes, RecordedTopic, TopicRetention};

    const ROOM: TopicRoom = TopicRoom {
        max_topics: 2,
        max_partitions: 5,
    };

    const SIZES: LogSizes = LogSizes {
        segment_bytes: 1 << 22,
        max_append_bytes: 1 << 16,
    };

    fn topic(id: u8, name: &str, partitions: u32) -> HeldTopic {
        let topic = RecordedTopic {
            id: Uuid::from_bytes([id; 16]),
            name: name.to_owned(),
            partitions,
            first_partitions: None,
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
            class: SIZES,
            sourced: 0,
        }
    }

    /// A broker creates again what a single one made before its expansion.
    #[test]
    fn a_topic_stays_as_it_was_first_created() {
        let mut topics = Topics::new();
        let first = HeldTopic {
            sourced: 3,
            ..topic(1, "orders", 3)
        };
        assert_eq!(topics.create(&first, ROOM, Ok(())), Ok(first.clone()));
        let again = topic(1, "orders", 3);
        assert_eq!(topics.create(&again, ROOM, Ok(())), Ok(first));
    }

    #[test]
    fn entries_decide_by_what_earlier_entries_made() {
        let mut topics = Topics::new();
        let orders = topic(1, "orders", 3);
        let larger = HeldTopic {
            segment_bytes: Some(1 << 21),
            ..orders.clone()
        };
        assert_eq!(topics.create(&orders, ROOM, Ok(())), Ok(orders.clone()));
        // The same request again is the same topic, also in a changed class.
        let mut again = orders.clone();
        again.class.segment_bytes *= 2;
        assert_eq!(topics.create(&again, ROOM, Ok(())), Ok(orders.clone()));
        assert_eq!(
            topics.create(&larger, ROOM, Ok(())),
            Err(CreateError::Exists)
        );
        assert_eq!(
            topics.create(&topic(1, "orders", 2), ROOM, Ok(())),
            Err(CreateError::Exists)
        );
        // Its name is taken, and three more partitions do not fit.
        assert_eq!(
            topics.create(&topic(2, "orders", 1), ROOM, Ok(())),
            Err(CreateError::Exists)
        );
        assert_eq!(
            topics.create(&topic(2, "events", 3), ROOM, Ok(())),
            Err(CreateError::Full)
        );
        let invalid = Err(CreateError::Invalid("policy".into()));
        assert_eq!(
            topics.create(&topic(2, "events", 1), ROOM, invalid.clone()),
            invalid.map(|()| orders.clone())
        );
        assert_eq!(
            topics.create(&topic(2, "events", 2), ROOM, Ok(())),
            Ok(topic(2, "events", 2))
        );
        assert_eq!(
            topics.create(&topic(3, "third", 1), ROOM, Ok(())),
            Err(CreateError::Full)
        );

        assert_eq!(topics.delete(orders.topic.id), Ok(true));
        assert_eq!(topics.delete(orders.topic.id), Ok(false));
        assert_eq!(
            topics.delete(Uuid::from_bytes([9; 16])),
            Err(DeleteError::Unknown)
        );
        // A deleted ID never comes back; its name and room are free.
        assert_eq!(
            topics.create(&orders, ROOM, Ok(())),
            Err(CreateError::Deleted)
        );
        assert_eq!(
            topics.create(&topic(4, "orders", 3), ROOM, Ok(())),
            Ok(topic(4, "orders", 3))
        );
    }

    /// A start decides every entry again, whatever the class is by then.
    #[test]
    fn a_topic_has_the_room_there_was_when_it_was_created() {
        let mut topics = Topics::new();
        let (first, second) = (topic(1, "first", 1), topic(2, "second", 1));
        let small = TopicRoom {
            max_topics: 1,
            ..ROOM
        };
        assert_eq!(topics.create(&first, ROOM, Ok(())), Ok(first));
        let refused = Err(CreateError::Full);
        assert_eq!(topics.create(&second, small, Ok(())), refused);
        assert_eq!(topics.create(&second, ROOM, Ok(())), Ok(second));
    }

    #[test]
    fn a_client_creates_no_topic_the_brokers_keep_for_themselves() {
        let mut topics = Topics::new();
        let catalog = topic(1, ozzy_config::CATALOG_TOPIC, 1);
        assert!(matches!(
            topics.create(&catalog, ROOM, Ok(())),
            Err(CreateError::Invalid(_))
        ));
        let mut second = topic(1, "orders", 2);
        second.topic.number = 1;
        assert!(matches!(
            topics.create(&second, ROOM, Ok(())),
            Err(CreateError::Invalid(_))
        ));
    }

    #[test]
    fn a_change_numbers_the_retention_of_the_topic_it_names() {
        let mut topics = Topics::new();
        let orders = topic(1, "orders", 2);
        assert_eq!(topics.create(&orders, ROOM, Ok(())), Ok(orders.clone()));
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
        assert_eq!(
            topics.create(&orders, ROOM, Ok(())),
            Err(CreateError::Exists)
        );
        assert!(matches!(
            topics.create(&changed, ROOM, Ok(())),
            Err(CreateError::Invalid(_))
        ));
        assert_eq!(topics.delete(orders.topic.id), Ok(true));
        assert_eq!(
            topics.with_retention(orders.topic.id, day.into(), 9),
            Err(ChangeError::Unknown)
        );
    }

    /// After an expansion the source holds what it added alone, and nothing
    /// that came later.
    #[test]
    fn partitions_start_at_the_source_only_if_a_single_broker_added_them() {
        let mut topics = Topics::new();
        let first = HeldTopic {
            sourced: 1,
            ..topic(1, "orders", 1)
        };
        assert_eq!(topics.create(&first, ROOM, Ok(())), Ok(first.clone()));
        let id = first.topic.id;
        for (partitions, single) in [(2, true), (4, false)] {
            let grown = topics.with_partitions(id, partitions, single, ROOM);
            topics.change(grown.unwrap());
        }
        let grown = topics.live().next().unwrap();
        let sourced = (0..4).map(|number| grown.creation(number, &[]).single);
        assert_eq!(sourced.collect::<Vec<_>>(), [true, true, false, false]);
    }

    #[test]
    fn a_topic_only_gets_more_partitions_and_only_those_there_is_room_for() {
        let mut topics = Topics::new();
        let orders = topic(1, "orders", 2);
        assert_eq!(topics.create(&orders, ROOM, Ok(())), Ok(orders.clone()));
        let id = orders.topic.id;
        let same = topics.with_partitions(id, 2, false, ROOM);
        assert_eq!(same, Ok(orders.clone()));
        assert!(matches!(
            topics.with_partitions(id, 1, false, ROOM),
            Err(ChangeError::Invalid(_))
        ));
        let most = ROOM.max_partitions as u32;
        assert_eq!(
            topics.with_partitions(id, most + 1, false, ROOM),
            Err(ChangeError::Full)
        );
        let grown = topics.with_partitions(id, most, false, ROOM).unwrap();
        assert_eq!(grown.topic.partitions, most);
        assert_eq!(grown.topic.coordinators(), 2);
        assert_eq!(grown.sourced, 0);
        topics.change(grown);
        // They take the room of other topics.
        assert_eq!(
            topics.create(&topic(2, "events", 1), ROOM, Ok(())),
            Err(CreateError::Full)
        );
        let unknown = Uuid::from_bytes([9; 16]);
        assert_eq!(
            topics.with_partitions(unknown, 3, false, ROOM),
            Err(ChangeError::Unknown)
        );
    }
}
