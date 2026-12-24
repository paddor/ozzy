//! What created topics are like: what the deployment gives them, and what
//! Kafka configs say about them.

use crate::altering::{Alterable, Change, Operation};
use crate::api::{error, sentinel};
use crate::configs;
use ozzy_config::TopicRetention;
use ozzy_proto::admin::TopicPolicy;

/// Configs about storage layout and flushing: accepted, and left to the
/// brokers.
const IGNORED: [&str; 11] = [
    "compression.type",
    "file.delete.delay.ms",
    "flush.messages",
    "flush.ms",
    "index.interval.bytes",
    "max.message.bytes",
    "preallocate",
    "segment.bytes",
    "segment.index.bytes",
    "segment.jitter.ms",
    "segment.ms",
];

/// Configs of which the gateway takes only the values it honors anyway.
const FIXED: [&str; 4] = [
    "cleanup.policy",
    "message.timestamp.type",
    "min.insync.replicas",
    "unclean.leader.election.enable",
];

/// How much of a topic a request has the brokers keep: each limit with 0 for
/// none, or `None` where the request names none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Limits {
    pub(super) age_secs: Option<u64>,
    /// Per partition.
    pub(super) bytes: Option<u64>,
}

/// What every topic a Kafka client creates has, beside its own retention.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Class {
    /// Bytes per segment file, from the deployment's `[runtime_topics]`;
    /// 0 without it.
    pub segment_bytes: u64,
    /// Copies that confirm a record: 1 on a single broker, 2 of 3 in disk
    /// quorum.
    pub copies: u8,
    /// Copies of each partition: every broker holds one.
    pub replicas: i16,
    /// The policy such a topic starts from: the deduplication of the
    /// deployment's `[runtime_topics]`, which Kafka has no config for.
    pub policy: TopicPolicy,
}

impl Class {
    /// The class of `brokers` brokers whose `[runtime_topics]` makes
    /// segments of `segment_bytes`, 0 without it, and deduplicates as
    /// `dedup` says: the window in milliseconds, then the identities and
    /// index bytes per partition.
    pub fn new(brokers: usize, segment_bytes: u64, dedup: Option<[u64; 3]>) -> Self {
        let [dedup_window_millis, dedup_entries, dedup_bytes] = dedup.unwrap_or_default();
        Self {
            segment_bytes,
            // A majority confirms: one broker of one, two of three.
            copies: u8::try_from(brokers / 2 + 1).unwrap_or(u8::MAX),
            replicas: i16::try_from(brokers).unwrap_or(i16::MAX),
            policy: TopicPolicy {
                dedup_window_millis,
                dedup_entries,
                dedup_bytes,
                ..TopicPolicy::default()
            },
        }
    }

    /// The configs of a created topic with `policy`.
    pub(super) fn config(&self, policy: &TopicPolicy) -> configs::Topic {
        let set = |value: u64| (value != 0).then_some(value);
        configs::Topic {
            segment_bytes: self.segment_bytes,
            retention_secs: set(policy.retention_age_secs),
            retention_bytes: set(policy.retention_bytes),
            copies: self.copies,
            created: true,
        }
    }

    /// The policy of a new topic with `configs`.
    pub(super) fn with(&self, configs: &[(&str, Option<&str>)]) -> Result<TopicPolicy, String> {
        let mut limits = Limits::default();
        for &(name, value) in configs {
            // A null value keeps the default.
            if let Some(value) = value {
                self.set(&mut limits, name, value)?;
            }
        }
        self.takes(limits.bytes)?;
        Ok(TopicPolicy {
            retention_age_secs: limits.age_secs.unwrap_or(0),
            retention_bytes: limits.bytes.unwrap_or(0),
            ..self.policy
        })
    }

    /// Whether the brokers take `bytes` as the most that a partition keeps.
    pub(super) fn takes(&self, bytes: Option<u64>) -> Result<(), String> {
        let targets = TopicRetention::byte_targets(self.segment_bytes);
        let bytes = bytes.filter(|&bytes| bytes != 0 && self.segment_bytes != 0);
        if bytes.is_none_or(|bytes| targets.contains(&bytes)) {
            return Ok(());
        }
        let (least, most) = targets.into_inner();
        let range = format!("retention.bytes is between {least} and {most}");
        Err(format!("with segments of {least} bytes, {range}"))
    }

    /// The limits that `asked` gives a created topic, or the code it is
    /// refused with.
    pub(super) fn altered(
        &self,
        asked: &Alterable<'_>,
        replaces: bool,
    ) -> Result<Limits, super::Refusal> {
        let invalid = |message: String| Err((error::INVALID_REQUEST, message));
        // Kafka gives what a request that replaces all does not name its default.
        let default = replaces.then_some(0);
        let mut limits = Limits {
            age_secs: default,
            bytes: default,
        };
        for (index, change) in asked.changes.iter().enumerate() {
            let name = change.name;
            if (asked.changes[..index].iter()).any(|earlier| earlier.name == name) {
                return invalid(format!("the request names {name} twice"));
            }
            match change {
                Change {
                    operation: Operation::Set,
                    value: Some(value),
                    ..
                } => self.set(&mut limits, name, value),
                Change {
                    operation: Operation::Set,
                    ..
                } => return invalid(format!("{name} has no value")),
                Change {
                    operation: Operation::Delete,
                    ..
                } => reset(&mut limits, name),
                _ => Err(format!("nothing is added to or taken from {name}")),
            }
            .map_err(|message| (error::INVALID_CONFIG, message))?;
        }
        Ok(limits)
    }

    /// Take `value` for config `name`. Retention goes to `limits`; configs
    /// that say what the gateway does anyway are checked; [`IGNORED`] ones are
    /// left to the brokers; any other is refused.
    fn set(&self, limits: &mut Limits, name: &str, value: &str) -> Result<(), String> {
        let copies = 1..=self.copies;
        match name {
            "retention.ms" => {
                let millis = bound(name, value)?;
                limits.age_secs = Some(millis.map_or(0, |millis| millis.div_ceil(1000)));
            }
            "retention.bytes" => limits.bytes = Some(bound(name, value)?.unwrap_or(0)),
            "cleanup.policy" if value == "delete" => {}
            "message.timestamp.type" if value == "CreateTime" => {}
            "unclean.leader.election.enable" if value == "false" => {}
            "min.insync.replicas" if value.parse().is_ok_and(|n: u8| copies.contains(&n)) => {}
            _ if IGNORED.contains(&name) => {}
            _ => return Err(format!("the gateway does not take {name}={value}")),
        }
        Ok(())
    }
}

/// Give config `name` its default: no limit.
fn reset(limits: &mut Limits, name: &str) -> Result<(), String> {
    match name {
        "retention.ms" => limits.age_secs = Some(0),
        "retention.bytes" => limits.bytes = Some(0),
        _ if IGNORED.contains(&name) || FIXED.contains(&name) => {}
        _ => return Err(format!("the gateway has no config {name}")),
    }
    Ok(())
}

/// A Kafka bound: -1 for none, or positive.
fn bound(name: &str, value: &str) -> Result<Option<u64>, String> {
    match value.parse::<i64>() {
        Ok(sentinel::NO_BOUND) => Ok(None),
        Ok(value) if value > 0 => Ok(u64::try_from(value).ok()),
        _ => Err(format!(
            "{name} is {} or positive, not {value}",
            sentinel::NO_BOUND
        )),
    }
}
