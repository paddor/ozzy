//! Topics for the admin console: every topic of the deployment as this
//! broker holds it, and the creation, change, and deletion of runtime topics.
//! These go through the catalog, as `Broker::create_topic` does, and answer
//! beside the other requests.

use super::{access::Asker, send};
use crate::{
    CheckedConfig,
    logs::{ChangeError, TopicRef, TopicSpec},
    serving::LogRuntime,
};
use omq_tokio::IdentitySocket;
use ozzy_config::{LogState, RetentionChange, TopicDeduplication, TopicDelay, TopicRetention};
use ozzy_proto::{
    GroupId, TopicId,
    admin::{
        NewTopic, PartitionName, RefusalKind, Reply, Request, TopicOrigin, TopicPolicy, TopicRow,
        TopicState, Topics,
    },
};
use ozzy_runtime::profiling;
use uuid::Uuid;

/// The admin owner's view of the topics and its way to the catalog.
#[derive(Debug)]
pub(super) struct TopicAdmin {
    runtime: LogRuntime,
    /// The topics of the configuration, which never change.
    configured: Vec<TopicRow>,
    /// The admin endpoint, to reply when a request ends.
    replies: IdentitySocket,
}

/// One change of a topic that is made at run time.
struct Change {
    topic: TopicId,
    /// What it changes, for the log and for refusals.
    what: &'static str,
    /// The reply once it is through on this broker.
    done: Reply,
}

impl TopicAdmin {
    pub(super) fn new(
        checked: &CheckedConfig,
        runtime: LogRuntime,
        replies: IdentitySocket,
    ) -> Self {
        let topics = checked.deployment.deployment().topics.iter();
        let configured = topics.filter_map(|(name, topic)| {
            let id = checked.identity.topics.get(name)?.id;
            Some(TopicRow {
                id: TopicId::from_bytes(*id.as_bytes()),
                name: name.clone(),
                partitions: topic.partitions,
                origin: TopicOrigin::Configured,
                state: TopicState::Ready,
                policy: policy(topic.retention, topic.deduplication, topic.delay),
            })
        });
        Self {
            configured: configured.collect(),
            runtime,
            replies,
        }
    }

    /// The revision of what this broker holds of the runtime topics.
    pub(super) fn revision(&self) -> u64 {
        self.runtime.revision()
    }

    /// Every topic: the configured ones, then those created at run time by
    /// ID.
    pub(super) fn topics(&self) -> Topics {
        let class = self.runtime.class();
        let created = self.runtime.topic_rows().into_iter();
        let created = created
            .filter(|(topic, _)| !topic.internal())
            .map(|(topic, state)| TopicRow {
                id: TopicId::from_bytes(*topic.id.as_bytes()),
                name: topic.name.to_string(),
                partitions: topic.partitions,
                origin: TopicOrigin::Created,
                state: match state {
                    LogState::Creating => TopicState::Creating,
                    LogState::Ready => TopicState::Ready,
                    // A topic partition leaves no tombstone.
                    LogState::Deleting | LogState::Deleted => TopicState::Deleting,
                },
                policy: policy(topic.retention, topic.deduplication, topic.delay),
            });
        let bound = |value: usize| u32::try_from(value).unwrap_or(u32::MAX);
        Topics {
            revision: self.revision(),
            max_topics: class.map_or(0, |class| bound(class.max_topics)),
            max_partitions: class.map_or(0, |class| bound(class.max_partitions)),
            rows: self.configured.iter().cloned().chain(created).collect(),
        }
    }

    /// The partitions of the runtime topics this broker holds, the catalog
    /// topic's among them.
    pub(super) fn partitions(&self) -> Vec<PartitionName> {
        let held = self.runtime.topic_rows().into_iter();
        held.flat_map(|(topic, _)| self.names(&topic)).collect()
    }

    fn names(&self, topic: &TopicRef) -> Vec<PartitionName> {
        let name = |partition| {
            let (group, _) = ozzy_config::runtime_partition_ids(topic.id, partition);
            let group = GroupId::from_bytes(*group.as_bytes());
            Some(PartitionName {
                group,
                topic: topic.name.to_string(),
                partition,
                shard: self.runtime.shard(group)?,
            })
        };
        (0..topic.partitions).filter_map(name).collect()
    }

    /// The name of topic `id`, if this broker holds it.
    pub(super) fn name(&self, id: TopicId) -> Option<String> {
        let configured = self.configured.iter().find(|topic| topic.id == id);
        configured.map(|topic| topic.name.clone()).or_else(|| {
            let held = self.runtime.topic_rows().into_iter();
            let mut held = held.filter(|(topic, _)| topic.id.as_bytes() == id.as_bytes());
            held.next().map(|(topic, _)| topic.name.to_string())
        })
    }

    /// Start what `request` asks for. `asker` gets the reply once this
    /// broker has done its part or the request failed.
    pub(super) fn change(&self, asker: Asker, request: Request) {
        match request {
            Request::CreateTopic(topic) => self.create(asker, topic),
            Request::DeleteTopic(topic) => self.delete(asker, topic),
            Request::SetRetention {
                topic,
                age_secs,
                bytes,
            } => {
                let change = RetentionChange {
                    max_age_secs: age_secs,
                    max_bytes: bytes,
                };
                let changed = self.runtime.set_retention(topic, change);
                let change = Change {
                    topic,
                    what: "the retention",
                    done: Reply::RetentionSet,
                };
                self.alter(asker, change, changed);
            }
            Request::AddPartitions { topic, partitions } => {
                let changed = self.runtime.add_partitions(topic, partitions);
                let change = Change {
                    topic,
                    what: "the partition count",
                    done: Reply::PartitionsAdded,
                };
                self.alter(asker, change, changed);
            }
            _ => {}
        }
    }

    /// Have `changed` make the `change`, unless the configuration sets that.
    fn alter(
        &self,
        asker: Asker,
        Change { topic, what, done }: Change,
        changed: impl Future<Output = Result<(), ChangeError>> + Send + 'static,
    ) {
        let mut configured = self.configured.iter();
        if configured.any(|configured| configured.id == topic) {
            let why = format!("the configuration sets {what} of this topic");
            let reply = Reply::refused(RefusalKind::Invalid, why);
            return send(&self.replies, &asker, &reply);
        }
        let replies = self.replies.clone();
        tokio::spawn(async move {
            let reply = match changed.await {
                Ok(()) => {
                    let message = format!("{} set {what} of topic {topic}", asker.caller);
                    profiling::log(profiling::Level::Info, &message);
                    done
                }
                Err(error) => Reply::refused(error.kind(), format!("set {what}: {error}")),
            };
            send(&replies, &asker, &reply);
        });
    }

    /// Start creating `topic`. `asker` gets the reply once this broker
    /// serves the topic or the request failed.
    fn create(&self, asker: Asker, topic: NewTopic) {
        let spec = spec(topic);
        let created = self.runtime.create_topic(&spec);
        let replies = self.replies.clone();
        tokio::spawn(async move {
            let name = &spec.name;
            let reply = match created.await {
                Ok(()) => {
                    let message = format!("{} created topic {name} ({})", asker.caller, spec.id);
                    profiling::log(profiling::Level::Info, &message);
                    Reply::TopicCreated(spec.id)
                }
                Err(error) => Reply::refused(error.kind(), format!("create topic {name}: {error}")),
            };
            send(&replies, &asker, &reply);
        });
    }

    /// Start deleting topic `topic`. `asker` gets the reply once this broker
    /// removed its copy or the request failed.
    fn delete(&self, asker: Asker, topic: TopicId) {
        let deleted = self.runtime.delete_topic(topic);
        let replies = self.replies.clone();
        tokio::spawn(async move {
            let reply = match deleted.await {
                Ok(live) => {
                    if live {
                        let message = format!("{} deleted topic {topic}", asker.caller);
                        profiling::log(profiling::Level::Info, &message);
                    }
                    Reply::TopicDeleted { live }
                }
                Err(error) => {
                    Reply::refused(error.kind(), format!("delete topic {topic}: {error}"))
                }
            };
            send(&replies, &asker, &reply);
        });
    }
}

/// A value of the admin form, which has 0 for none.
fn limit(value: u64) -> Option<u64> {
    (value != 0).then_some(value)
}

/// The spec of a topic an admin asks for, under a new ID.
fn spec(topic: NewTopic) -> TopicSpec {
    let id = Uuid::now_v7();
    let policy = topic.policy;
    let (_, random) = id.as_bytes().split_at(8);
    // A recorded seed is a signed TOML integer.
    let seed = <[u8; 8]>::try_from(random).map_or(0, u64::from_be_bytes) >> 1;
    TopicSpec {
        id: TopicId::from_bytes(*id.as_bytes()),
        name: topic.name,
        partitions: topic.partitions,
        partitioner_seed: seed,
        segment_bytes: None,
        retention: TopicRetention {
            max_age_secs: limit(policy.retention_age_secs),
            max_bytes: limit(policy.retention_bytes),
        },
        deduplication: limit(policy.dedup_window_millis).map(|window| TopicDeduplication {
            window_millis: window,
            max_entries: policy.dedup_entries,
            max_bytes: policy.dedup_bytes,
        }),
        delay: limit(policy.delay_secs).map(|max_secs| TopicDelay {
            max_secs,
            max_entries: policy.delay_entries,
        }),
        producer_idle_secs: None,
    }
}

/// The admin form of a topic's policy.
fn policy(
    retention: TopicRetention,
    deduplication: Option<TopicDeduplication>,
    delay: Option<TopicDelay>,
) -> TopicPolicy {
    TopicPolicy {
        retention_age_secs: retention.max_age_secs.unwrap_or(0),
        retention_bytes: retention.max_bytes.unwrap_or(0),
        dedup_window_millis: deduplication.map_or(0, |policy| policy.window_millis),
        dedup_entries: deduplication.map_or(0, |policy| policy.max_entries),
        dedup_bytes: deduplication.map_or(0, |policy| policy.max_bytes),
        delay_secs: delay.map_or(0, |policy| policy.max_secs),
        delay_entries: delay.map_or(0, |policy| policy.max_entries),
    }
}
