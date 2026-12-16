//! Offline expansion of a single broker into the first of three.
//!
//! The source keeps its stores. Each one becomes the first copy of a
//! replicated group: normal in the view the source leads, with everything it
//! held committed. The three-broker identity is published last, so a stop at
//! any point leaves either the single broker, stores that the next `expand`
//! finishes, or a finished expansion. `serve` refuses the stores in between.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use ozzy_config::{
    BrokerIdentity, DeploymentIdentity, DeploymentMode, HostResources, LOG_DIRECTORY,
    ValidatedDeployment,
};
use ozzy_journal_segment::StoreExpansion;

use crate::{
    ApplicationShards, CheckedConfig, DevicePools, JournalConfig, JournalPlan, PartitionJournal,
    StartupError, check_volumes, failure, files, io_error, load_broker_identity, provisioning,
};

/// Expand the stopped single broker `broker` into the source of `three`,
/// the three-broker deployment that names it in `cluster.expanded_from`.
///
/// `identity` holds the single broker's shared identity. Once every check
/// passed, the three-broker identity is staged beside it, every partition
/// store is converted, and the new identity then takes the place of the
/// old one. Copy it to the other two brokers; they provision as newcomers.
/// A single identity derived from `cluster.id` expands into the derived
/// one, which [`crate::provision`] derives on the other brokers. A call on
/// a finished expansion checks the identities only. Returns the number of
/// partition stores.
///
/// # Errors
///
/// Fails on another source, on runtime logs or created topics on this
/// broker (so on every broker with `[runtime_topics]`), on changed
/// topics, and on any store or file failure. The identity stays then.
pub async fn expand(
    three: ValidatedDeployment,
    broker: &str,
    identity: &Path,
    local_identity: &Path,
    host: &HostResources,
) -> Result<usize, StartupError> {
    if three.deployment().cluster.expanded_from.as_deref() != Some(broker) {
        return Err(not_source(broker));
    }
    let single = single(&three, broker)?;
    let staged = staged(identity);
    let limit = provisioning::identity_byte_limit(&three)?;
    let found = DeploymentIdentity::decode(&provisioning::read_bounded(identity, limit)?)?;
    let source = Source {
        broker,
        local_identity,
        host,
    };
    if found.mode == DeploymentMode::Three {
        // Every store was converted before the identity was replaced, and
        // the group may have served since.
        files::remove_if_present(&staged)?;
        let checked = source.check((single, three), None, found)?;
        check_volumes(&checked.three, &checked.local)?;
        return Ok(checked.three.plan.partitions.len());
    }
    let restaged = files::exists(&staged)?;
    let new = if restaged {
        DeploymentIdentity::decode(&provisioning::read_bounded(&staged, limit)?)?
    } else {
        expanded(&single, &three, &found)?
    };
    let checked = source
        .check((single, three), Some(found), new)
        .map_err(|error| {
            if restaged {
                let staged = staged.display();
                failure(format!(
                    "{error}, with the identity {staged} that an earlier expand staged"
                ))
            } else {
                error
            }
        })?;
    refuse_runtime_logs(&checked.three)?;
    check_volumes(&checked.single, &checked.local)?;
    if !restaged {
        files::publish(&staged, &checked.three.identity.encode()?, false)?;
    }
    let converted = expand_stores(&checked.single, &checked.three, &checked.local).await?;
    std::fs::rename(&staged, identity).map_err(|error| io_error(identity, error))?;
    files::sync_directory(files::parent_or_dot(identity))?;
    Ok(converted)
}

fn not_source(broker: &str) -> StartupError {
    failure(format!(
        "broker {broker} is not the source of the expansion"
    ))
}

/// The three-broker identity that expands `alone`. A single identity
/// derived from the cluster ID expands into the derived one. Any other
/// keeps its IDs, and the newcomers get new ones.
fn expanded(
    single: &ValidatedDeployment,
    three: &ValidatedDeployment,
    alone: &DeploymentIdentity,
) -> Result<DeploymentIdentity, StartupError> {
    if three.deployment().cluster.id.is_some() && single.derive_identity()? == *alone {
        return Ok(three.derive_identity()?);
    }
    Ok(three.expand_identity(alone, uuid::Uuid::now_v7)?)
}

/// The source broker of an expansion and where its host keeps its state.
struct Source<'a> {
    broker: &'a str,
    local_identity: &'a Path,
    host: &'a HostResources,
}

/// Both configurations of the source, checked, and its local identity.
struct Checked {
    single: CheckedConfig,
    three: CheckedConfig,
    local: BrokerIdentity,
}

impl Source<'_> {
    /// Check that `new` expands `alone` on this broker, for the
    /// configurations `single` and `three`, and load its local identity.
    /// Without `alone`, `new` is a finished expansion, checked against the
    /// single identity it came from.
    fn check(
        &self,
        (single, three): (ValidatedDeployment, ValidatedDeployment),
        alone: Option<DeploymentIdentity>,
        new: DeploymentIdentity,
    ) -> Result<Checked, StartupError> {
        let broker = self.broker;
        let source = (new.brokers.get(broker).copied())
            .filter(|id| new.expanded_from == Some(*id))
            .ok_or_else(|| not_source(broker))?;
        let three = provisioning::checked(three, new, broker, self.host)?;
        let alone = match alone {
            Some(alone) => alone,
            None => single_identity(&single, &three)?,
        };
        if alone.brokers.get(broker) != Some(&source)
            || alone.principals.get(broker) != three.identity.principals.get(broker)
            || !expands(&alone, &three.identity)
        {
            return Err(failure("the identity does not expand this broker"));
        }
        let single = provisioning::checked(single, alone, broker, self.host)?;
        let local = load_broker_identity(&single, self.local_identity)?;
        three
            .deployment
            .check_broker_identity(&three.identity, broker, &local)?;
        Ok(Checked {
            single,
            three,
            local,
        })
    }
}

/// Whether `new` keeps the cluster, topics, topic policies and partitions
/// of `alone`.
fn expands(alone: &DeploymentIdentity, new: &DeploymentIdentity) -> bool {
    alone.cluster == new.cluster
        && alone.topics.iter().all(|(name, topic)| {
            new.topics.get(name).is_some_and(|kept| {
                kept.id == topic.id
                    && kept.partitioner == topic.partitioner
                    && kept.partitioner_seed == topic.partitioner_seed
                    && kept.dedup_window_millis == topic.dedup_window_millis
                    && kept.delay_max_millis == topic.delay_max_millis
                    && kept.partitions.len() == topic.partitions.len()
                    && kept
                        .partitions
                        .iter()
                        .zip(&topic.partitions)
                        .all(|(new, old)| {
                            new.group == old.group
                                && new.incarnation == old.incarnation
                                && new.config_epoch == old.config_epoch
                        })
            })
        })
}

/// Where `expand` keeps the three-broker identity until the stores are done.
fn staged(identity: &Path) -> std::path::PathBuf {
    let mut name = identity.as_os_str().to_owned();
    name.push(".expanding");
    name.into()
}

/// The single-broker deployment `three` expands: its source alone.
fn single(three: &ValidatedDeployment, broker: &str) -> Result<ValidatedDeployment, StartupError> {
    let mut config = three.deployment().clone();
    config.cluster.mode = DeploymentMode::Single;
    config.cluster.expanded_from = None;
    config.brokers.retain(|name, _| name == broker);
    for kept in config.brokers.values_mut() {
        kept.endpoints.follower_pub = None;
    }
    Ok(config.validate()?)
}

/// The single identity a finished expansion came from, rebuilt for the
/// checks a repeated call makes.
fn single_identity(
    single: &ValidatedDeployment,
    three: &CheckedConfig,
) -> Result<DeploymentIdentity, StartupError> {
    let new = &three.identity;
    let name = &three.plan.name;
    let source = new.brokers[name];
    let mut topics = new.topics.clone();
    for topic in topics.values_mut() {
        for partition in &mut topic.partitions {
            partition.members = vec![source];
        }
    }
    let alone = DeploymentIdentity {
        cluster: new.cluster,
        mode: DeploymentMode::Single,
        brokers: BTreeMap::from([(name.clone(), source)]),
        principals: BTreeMap::from([(name.clone(), new.principals[name])]),
        topics,
        expanded_from: None,
    };
    single.check_identity(&alone)?;
    Ok(alone)
}

/// Convert every partition store of `local`, which `single` configures,
/// into the source copy `three` configures. Returns the number of stores.
async fn expand_stores(
    single: &CheckedConfig,
    three: &CheckedConfig,
    local: &BrokerIdentity,
) -> Result<usize, StartupError> {
    let old = JournalPlan::from_trusted_deployment(single, local)?;
    let new = JournalPlan::from_trusted_deployment(three, local)?;
    let mut pairs = Vec::with_capacity(new.partitions.len());
    for partition in new.partitions {
        let before = old
            .partitions
            .iter()
            .find(|old| {
                old.placement.topic == partition.placement.topic
                    && old.placement.partition == partition.placement.partition
            })
            .cloned()
            .ok_or_else(|| failure("the single broker lacks a partition"))?;
        pairs.push((before, partition));
    }
    let count = pairs.len();
    let pairs = Arc::new(pairs);
    let (devices, lanes) = DevicePools::start(&three.plan)?;
    let application = ApplicationShards::start(&three.plan, lanes, move |mut context| {
        let pairs = pairs.clone();
        async move {
            let mine = pairs
                .iter()
                .filter(|(_, new)| new.placement.shard == context.plan.id);
            for (old, new) in mine {
                if context.shutdown.is_closed() {
                    return Ok(());
                }
                old.expand_store(new, context.io.clone()).await?;
            }
            context.ready()?;
            context.shutdown.closed().await;
            Ok(())
        }
    })
    .await;
    let result = match application {
        Ok(application) => application.shutdown().await,
        Err(error) => Err(error),
    };
    devices.shutdown().await;
    result.map(|()| count)
}

/// A runtime log has no single-broker history to expand: refuse a broker
/// that holds a record of one. A partition of a created topic is such a
/// log, and so is the catalog topic's that every broker with
/// `[runtime_topics]` holds.
fn refuse_runtime_logs(three: &CheckedConfig) -> Result<(), StartupError> {
    for device in three.local_broker()?.devices.values() {
        let logs = device.root.join(LOG_DIRECTORY);
        let entries = match std::fs::read_dir(&logs) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_error(&logs, error)),
        };
        for entry in entries {
            let entry = entry.map_err(|error| io_error(&logs, error))?;
            if entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "record")
            {
                return Err(failure(format!(
                    "{}: runtime logs and created topics cannot be expanded, and a \
                     broker with [runtime_topics] holds its catalog topic",
                    logs.display()
                )));
            }
        }
    }
    Ok(())
}

impl PartitionJournal {
    /// Convert this single-broker store into the source copy `replicated`
    /// configures, on the shard's own backend lane. A converted store is
    /// left as it is; one an interrupted call left half done is finished.
    ///
    /// # Errors
    ///
    /// Fails unless this is the single-broker journal of the partition
    /// `replicated` expands, and on a store in any other state.
    pub async fn expand_store(
        &self,
        replicated: &Self,
        io: ozzy_io::Local,
    ) -> Result<StoreExpansion, StartupError> {
        let (JournalConfig::Local(local), JournalConfig::Replicated(three), Some(expansion)) =
            (&self.config, &replicated.config, replicated.expansion)
        else {
            return Err(failure("an expansion converts a single-broker store"));
        };
        if local.identity != three.identity || local.root != three.root {
            return Err(failure("an expansion keeps the store of each partition"));
        }
        ozzy_journal_segment::expand_store(
            local.root.clone(),
            io,
            ozzy_journal_segment::ExpandedStore {
                identity: local.identity,
                single: &local.configuration.encode(),
                replicated: &three.configuration.encode(),
                view: expansion.view,
            },
            crate::journals::generation(),
            local.limits,
        )
        .await
        .map_err(|source| StartupError::Journal {
            path: local.root.clone(),
            source: source.into(),
        })
    }
}
