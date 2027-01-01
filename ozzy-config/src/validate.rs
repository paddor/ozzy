mod access;
mod broker;
mod endpoints;

use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

use crate::{
    Broker, ConfigError, Deployment, DeploymentMode, Shard, invalid,
    schema::{MAX_APPEND_BYTES, MAX_CLIENTS, MAX_DELAY_ENTRIES},
};
use broker::validate_broker;
use endpoints::Used;

/// Structurally valid configuration. Host checks are performed for the selected
/// broker separately; another broker may have different CPUs and storage paths.
#[derive(Debug, Clone)]
pub struct ValidatedDeployment {
    pub(crate) deployment: Deployment,
    /// Each broker's shards by ID, with the one that a broker without a list
    /// gets. Read these, not the ones in `deployment`.
    pub(crate) shards: BTreeMap<String, Vec<Shard>>,
}

impl Deployment {
    /// Parse a document, rejecting typos instead of silently ignoring settings.
    pub fn parse(input: &str) -> Result<Self, ConfigError> {
        Ok(toml::from_str(input)?)
    }

    /// Check deployment-wide contracts without touching storage or starting workers.
    pub fn validate(self) -> Result<ValidatedDeployment, ConfigError> {
        self.check_counts()?;
        let mut ids = BTreeSet::new();
        optional_id(self.cluster.id, &mut ids, "cluster.id")?;
        if self.cluster.max_clock_offset_millis == 0 {
            return Err(invalid(
                "cluster.max_clock_offset_millis",
                "must be positive",
            ));
        }
        if let Some(source) = &self.cluster.expanded_from {
            require(
                self.cluster.mode == DeploymentMode::Three && self.brokers.contains_key(source),
                "cluster.expanded_from",
                "must name a broker of a three-broker deployment",
            )?;
        }
        validate_topics(&self, &mut ids)?;
        validate_logs(&self)?;
        validate_runtime_topics(&self)?;
        let max_append = self.max_append_bytes();
        let mut endpoints = Used::default();
        let mut shards = BTreeMap::new();
        for (name, broker) in &self.brokers {
            safe_name(name, "brokers")?;
            let path = format!("brokers.{name}");
            optional_id(broker.id, &mut ids, &path)?;
            endpoints.broker(broker, &path)?;
            let local = validate_broker(broker, &path)?;
            self.validate_overrides(broker, &local, &path)?;
            check_append_backing(broker, &local, max_append, &path)?;
            shards.insert(name.clone(), local);
        }
        endpoints.transports(&self.brokers)?;
        access::validate(&self)?;
        Ok(ValidatedDeployment {
            deployment: self,
            shards,
        })
    }

    /// Broker membership, resource limits and topic count.
    fn check_counts(&self) -> Result<(), ConfigError> {
        let expected = match self.cluster.mode {
            DeploymentMode::Single => 1,
            DeploymentMode::Three => 3,
        };
        require(
            self.brokers.len() == expected,
            "brokers",
            "membership must match the explicit single or three mode",
        )?;
        require(
            self.cluster.mode == DeploymentMode::Single
                || self.brokers.values().all(|broker| {
                    let endpoints = &broker.endpoints;
                    endpoints.broker_peer.is_some() && endpoints.follower_pub.is_some()
                }),
            "brokers",
            "with mode three, every broker needs the endpoints broker_peer and follower_pub",
        )?;
        require(
            self.limits.max_topics > 0
                && self.limits.max_partitions > 0
                && (1..=MAX_CLIENTS).contains(&self.limits.max_clients),
            "limits",
            "resource limits must be positive; max_clients at most 4096",
        )?;
        require(
            !self.topics.is_empty() && self.topics.len() <= self.limits.max_topics,
            "topics",
            "topic count must be nonzero and fit max_topics",
        )
    }

    fn validate_overrides(
        &self,
        broker: &Broker,
        local: &[Shard],
        path: &str,
    ) -> Result<(), ConfigError> {
        let mut overrides = BTreeSet::new();
        for placement in &broker.topology.partitions {
            let topic = self
                .topics
                .get(&placement.topic)
                .ok_or_else(|| invalid(path, "placement refers to an unknown topic"))?;
            require(
                placement.partition < topic.partitions
                    && local.iter().any(|shard| shard.id == placement.shard)
                    && overrides.insert((&placement.topic, placement.partition)),
                path,
                "invalid or duplicate partition placement",
            )?;
        }
        Ok(())
    }
}

/// One accepted APPEND needs receive backing and two canonical buffers while
/// its destination admits work. Leave one further body for framing and
/// in-flight settlement.
fn check_append_backing(
    broker: &Broker,
    local: &[Shard],
    max_append: u64,
    path: &str,
) -> Result<(), ConfigError> {
    for shard in local {
        let device = broker.device(&shard.device)?;
        require(
            max_append
                .checked_mul(4)
                .is_some_and(|bytes| shard.budget.resident_bytes >= bytes),
            path,
            "shard byte budget must cover APPEND receive and preparation backing",
        )?;
        require(
            device.workers.queued_bytes >= max_append,
            path,
            "device byte budget must hold a maximum APPEND",
        )?;
    }
    Ok(())
}

impl ValidatedDeployment {
    /// Immutable source settings. Changes require validation again.
    pub fn deployment(&self) -> &Deployment {
        &self.deployment
    }
}

/// The runtime log class obeys the size rules of a topic, and its logs
/// share the partition bound with the configured topics.
fn validate_logs(config: &Deployment) -> Result<(), ConfigError> {
    let Some(logs) = config.logs else {
        return Ok(());
    };
    let partitions = config
        .topics
        .values()
        .map(|topic| topic.partitions as usize)
        .sum::<usize>();
    require(
        logs.max_logs > 0
            && partitions
                .checked_add(logs.max_logs)
                .is_some_and(|total| total <= config.limits.max_partitions),
        "logs.max_logs",
        "log count must be nonzero and fit max_partitions beside the topics",
    )?;
    validate_sizes(
        (logs.max_append_bytes, "logs.max_append_bytes"),
        (logs.segment_bytes, "logs.segment_bytes"),
    )
}

/// The runtime topic class obeys the size rules of a topic, and its topics
/// and partitions share the bounds with the configured topics, the runtime
/// logs, and the catalog topic.
fn validate_runtime_topics(config: &Deployment) -> Result<(), ConfigError> {
    let Some(class) = config.catalog_class() else {
        return Ok(());
    };
    // Without the class, the catalog alone needs the room.
    let configured = config.runtime_topics.is_some();
    let path = |class: &'static str, limit: &'static str| if configured { class } else { limit };
    // The catalog topic takes one topic and one partition beside the class.
    let partitions = config
        .topics
        .values()
        .map(|topic| topic.partitions as usize)
        .chain(config.logs.map(|logs| logs.max_logs))
        .chain([1])
        .try_fold(class.max_partitions, usize::checked_add);
    let topics = [config.topics.len(), 1]
        .into_iter()
        .try_fold(class.max_topics, usize::checked_add);
    require(
        (class.max_topics > 0 || !configured)
            && topics.is_some_and(|total| total <= config.limits.max_topics),
        path("runtime_topics.max_topics", "limits.max_topics"),
        "topic count must be nonzero and fit max_topics beside the configured topics and the catalog",
    )?;
    require(
        (class.max_partitions > 0 || !configured)
            && partitions.is_some_and(|total| total <= config.limits.max_partitions),
        path("runtime_topics.max_partitions", "limits.max_partitions"),
        "partition count must be nonzero and fit max_partitions beside topics, logs, and the catalog",
    )?;
    if let Some(policy) = class.deduplication {
        validate_deduplication(policy, "runtime_topics")?;
    }
    validate_sizes(
        (class.max_append_bytes, "runtime_topics.max_append_bytes"),
        (class.segment_bytes, "runtime_topics.segment_bytes"),
    )
}

/// The append bound and segment size of a topic or of the log class, each
/// with the path a refusal names.
fn validate_sizes(
    (max_append_bytes, append_path): (u64, &str),
    (segment_bytes, segment_path): (u64, &str),
) -> Result<(), ConfigError> {
    require(
        max_append_bytes > 0 && max_append_bytes <= MAX_APPEND_BYTES,
        append_path,
        "max_append_bytes must be at most 8 MiB",
    )?;
    require(
        crate::schema::segment_fits(segment_bytes, max_append_bytes),
        segment_path,
        "segment must be aligned and leave framing space beyond max_append_bytes",
    )
}

fn validate_topics(config: &Deployment, ids: &mut BTreeSet<Uuid>) -> Result<(), ConfigError> {
    let mut partitions = 0_usize;
    for (name, topic) in &config.topics {
        safe_name(name, "topics")?;
        let path = format!("topics.{name}");
        optional_id(topic.id, ids, &path)?;
        partitions = partitions
            .checked_add(topic.partitions as usize)
            .ok_or_else(|| invalid(&path, "partition count overflow"))?;
        require(
            topic.partitions > 0 && partitions <= config.limits.max_partitions,
            &path,
            "partition count must be nonzero and fit aggregate max_partitions",
        )?;
        validate_sizes(
            (topic.max_append_bytes, &path),
            (topic.segment_bytes, &path),
        )?;
        check_partitions(topic.partitions, topic.max_append_bytes)
            .map_err(|reason| invalid(format!("{path}.partitions"), reason))?;
        validate_policies(
            &Policies {
                segment_bytes: topic.segment_bytes,
                retention: topic.retention,
                deduplication: topic.deduplication,
                delay: topic.delay,
                producer_idle_secs: topic.producer_idle_secs,
            },
            &path,
        )?;
    }
    Ok(())
}

/// Whether one topic may have `partitions` partitions where one append holds
/// `max_append_bytes`. A group's plan names all partitions of its topic, and
/// the broker appends it in one piece.
pub fn check_partitions(partitions: u32, max_append_bytes: u64) -> Result<(), String> {
    let most = ozzy_proto::group::max_partitions(max_append_bytes);
    if partitions as usize <= most {
        return Ok(());
    }
    Err(format!(
        "one topic has at most {most} partitions with appends of {max_append_bytes} bytes, \
         not {partitions}"
    ))
}

/// The policies of one topic, configured or created at run time.
pub(crate) struct Policies {
    pub(crate) segment_bytes: u64,
    pub(crate) retention: crate::TopicRetention,
    pub(crate) deduplication: Option<crate::TopicDeduplication>,
    pub(crate) delay: Option<crate::TopicDelay>,
    pub(crate) producer_idle_secs: u64,
}

/// Retention, idle expiry, deduplication and delay of the topic at `path`.
pub(crate) fn validate_policies(topic: &Policies, path: &str) -> Result<(), ConfigError> {
    require(
        topic
            .retention
            .max_age_secs
            .is_none_or(|age| age > 0 && age.checked_mul(1000).is_some()),
        &format!("{path}.retention.max_age_secs"),
        "age must be positive and fit milliseconds",
    )?;
    let targets = crate::TopicRetention::byte_targets(topic.segment_bytes);
    let (least, most) = (targets.start(), targets.end());
    require(
        (topic.retention.max_bytes).is_none_or(|bytes| targets.contains(&bytes)),
        &format!("{path}.retention.max_bytes"),
        &format!("with segments of {least} bytes, a byte target is between {least} and {most}"),
    )?;
    require(
        topic.producer_idle_secs > 0 && topic.producer_idle_secs.checked_mul(1000).is_some(),
        &format!("{path}.producer_idle_secs"),
        "idle expiry must be positive and fit milliseconds",
    )?;
    if let Some(policy) = topic.deduplication {
        validate_deduplication(policy, path)?;
    }
    if let Some(delay) = topic.delay {
        validate_delay(topic, delay, path)?;
    }
    Ok(())
}

fn validate_delay(
    topic: &Policies,
    delay: crate::TopicDelay,
    path: &str,
) -> Result<(), ConfigError> {
    let path = format!("{path}.delay");
    require(
        topic.deduplication.is_none(),
        &path,
        "delay cannot be combined with deduplication",
    )?;
    require(
        delay.max_millis().is_some(),
        &format!("{path}.max_secs"),
        "maximum delay must be positive and fit milliseconds",
    )?;
    require(
        delay.max_entries > 0 && delay.max_entries <= MAX_DELAY_ENTRIES,
        &format!("{path}.max_entries"),
        "held record limit must be positive and at most 4294967296",
    )
}

fn validate_deduplication(
    policy: crate::TopicDeduplication,
    path: &str,
) -> Result<(), ConfigError> {
    require(
        policy.window_millis > 0,
        &format!("{path}.deduplication.window_millis"),
        "window must be positive",
    )?;
    require(
        policy.max_entries > 0
            && usize::try_from(policy.max_entries).is_ok()
            && isize::try_from(policy.max_bytes).is_ok()
            && policy
                .max_entries
                .checked_mul(32)
                .is_some_and(|minimum| minimum <= policy.max_bytes),
        &format!("{path}.deduplication"),
        "positive entry and byte bounds must fit the native index and its encoded identity rows",
    )
}

pub(crate) fn safe_name(name: &str, path: &str) -> Result<(), ConfigError> {
    require(
        (1..=128).contains(&name.len())
            && name
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_.".contains(&byte)
            }),
        path,
        "names must be lowercase ASCII path components, 1..128 bytes, starting with a letter or digit",
    )
}

pub(crate) fn optional_id(
    id: Option<Uuid>,
    used: &mut BTreeSet<Uuid>,
    path: &str,
) -> Result<(), ConfigError> {
    if let Some(id) = id {
        require(
            !id.is_nil() && used.insert(id),
            path,
            "zero or reused persistent identity",
        )?;
    }
    Ok(())
}

pub(crate) fn require(condition: bool, path: &str, reason: &str) -> Result<(), ConfigError> {
    if condition {
        Ok(())
    } else {
        Err(invalid(path, reason))
    }
}
