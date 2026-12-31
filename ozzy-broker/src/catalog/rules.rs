//! Which topics this broker takes into the catalog, and those that every broker
//! of the deployment holds.

use crate::logs::{CreateError, HeldTopic, TopicSpec};
use crate::serving::LogHandles;
use ozzy_config::{CatalogEntry, TopicClass, TopicRoom};
use ozzy_proto::access::internal_topic;
use std::sync::Arc;

/// The bounds of topics made at run time.
#[derive(Debug)]
pub(super) struct Rules {
    handles: Arc<LogHandles>,
    /// This broker's class, for the entries it makes.
    class: TopicClass,
}

impl Rules {
    pub(super) const fn new(handles: Arc<LogHandles>, class: TopicClass) -> Self {
        Self { handles, class }
    }

    pub(super) const fn handles(&self) -> &Arc<LogHandles> {
        &self.handles
    }

    /// The entry that creates the topic `spec` asks for.
    pub(super) fn creation(&self, spec: &TopicSpec) -> Result<CatalogEntry, CreateError> {
        if internal_topic(&spec.name) {
            return Err(CreateError::Invalid("the brokers keep such names".into()));
        }
        let held = HeldTopic::new(spec, self.class.sizes());
        self.handles.check_topic(&held)?;
        let HeldTopic {
            topic,
            segment_bytes,
            class,
            ..
        } = held;
        Ok(CatalogEntry::Create {
            segment_bytes,
            class,
            single: self.single(),
            room: self.room(),
            topic,
        })
    }

    /// Whether the deployment is a single broker, for the entries it makes.
    pub(super) fn single(&self) -> bool {
        self.handles.single()
    }

    /// The room this broker's class has for topics, for the entries it makes.
    pub(super) const fn room(&self) -> TopicRoom {
        TopicRoom {
            max_topics: self.class.max_topics,
            max_partitions: self.class.max_partitions,
        }
    }

    /// Whether every broker takes `held`, new or changed.
    pub(super) fn valid(&self, held: &HeldTopic) -> Result<(), CreateError> {
        // Trouble of this broker alone is no verdict on the entry, and the
        // entry itself names the room there was.
        match self.handles.check_topic(held) {
            Err(
                CreateError::Failed(_)
                | CreateError::Full
                | CreateError::Busy
                | CreateError::Stopped,
            ) => Ok(()),
            valid => valid,
        }
    }
}
