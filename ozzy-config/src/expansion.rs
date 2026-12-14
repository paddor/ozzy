//! The three-broker identity a single broker's identity becomes.

use uuid::Uuid;

use crate::identity::Purpose;
use crate::validate::require;
use crate::{ConfigError, DeploymentIdentity, DeploymentMode, ValidatedDeployment, invalid};

impl ValidatedDeployment {
    /// The shared identity of this three-broker deployment when `single`,
    /// the identity of its `cluster.expanded_from` broker alone, is expanded.
    ///
    /// Every ID `single` holds stays: the cluster, the source broker and its
    /// principal, every topic, partition group and incarnation, and the
    /// configuration epoch. The other two brokers take IDs from `next_id`,
    /// unless the configuration fixes them. Members rotate per partition as
    /// [`ValidatedDeployment::initialize`] rotates them.
    ///
    /// # Errors
    ///
    /// Fails without `cluster.expanded_from`, on an identity that is not
    /// that broker's single one, and on topics, partition counts or topic
    /// policies that differ from `single`.
    pub fn expand_identity(
        &self,
        single: &DeploymentIdentity,
        mut next_id: impl FnMut() -> Uuid,
    ) -> Result<DeploymentIdentity, ConfigError> {
        let config = &self.deployment;
        let source = config
            .cluster
            .expanded_from
            .as_deref()
            .ok_or_else(|| invalid("cluster.expanded_from", "an expansion names its source"))?;
        require(
            single.mode == DeploymentMode::Single
                && single.brokers.len() == 1
                && single.brokers.contains_key(source)
                && single.expanded_from.is_none()
                && config.cluster.id.is_none_or(|id| id == single.cluster),
            "identity",
            "an expansion starts from the single identity of its source broker",
        )?;
        require(
            single.topics.len() == config.topics.len()
                && config.topics.iter().all(|(name, topic)| {
                    single
                        .topics
                        .get(name)
                        .is_some_and(|stored| stored.partitions.len() == topic.partitions as usize)
                }),
            "identity.topics",
            "an expansion keeps the topics and partition counts of the single broker",
        )?;
        let principal = single
            .principals
            .get(source)
            .ok_or_else(|| invalid("identity.principals", "source principal missing"))?;
        let half = |half: u32| {
            let start = if half == 0 { 0 } else { 16 };
            let mut bytes = [0; 16];
            bytes.copy_from_slice(&principal[start..start + 16]);
            Uuid::from_bytes(bytes)
        };
        let partition = |name: &str, number: u32| &single.topics[name].partitions[number as usize];
        let expanded = self.identify(single.cluster, &mut |purpose| match purpose {
            Purpose::Broker(name) if name == source => single.brokers[source],
            Purpose::Principal(name, number) if name == source => half(number),
            Purpose::Topic(name) => single.topics[name].id,
            Purpose::Group(name, number) => partition(name, number).group,
            Purpose::Incarnation(name, number) => partition(name, number).incarnation,
            Purpose::Broker(_) | Purpose::Principal(..) => next_id(),
        })?;
        keeps_topics(single, &expanded)?;
        Ok(expanded)
    }
}

/// The topic table follows the new configuration. A changed hash seed,
/// window or delay would reinterpret the single broker's history.
fn keeps_topics(
    single: &DeploymentIdentity,
    expanded: &DeploymentIdentity,
) -> Result<(), ConfigError> {
    for (name, topic) in &expanded.topics {
        let stored = &single.topics[name];
        require(
            topic.id == stored.id
                && topic.partitioner == stored.partitioner
                && topic.partitioner_seed == stored.partitioner_seed
                && topic.dedup_window_millis == stored.dedup_window_millis
                && topic.delay_max_millis == stored.delay_max_millis
                && topic
                    .partitions
                    .iter()
                    .zip(&stored.partitions)
                    .all(|(new, old)| {
                        new.partition == old.partition
                            && new.group == old.group
                            && new.incarnation == old.incarnation
                            && new.config_epoch == old.config_epoch
                    }),
            "identity.topics",
            "an expansion keeps the hash seed, window and maximum delay of every topic",
        )?;
    }
    Ok(())
}
