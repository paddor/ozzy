//! Native actor construction from checked journal and deployment bounds.

use crate::{CheckedConfig, JournalConfig, OpenedPartition, PartitionAuthority, StartupError};
use ozzy_config::{PartitionPlacement, TopicDelay};
use ozzy_proto::{LinkSessionId, NodeId, PartitionIncarnation};
use ozzy_replication::{PipelineLimits, driver::Timing, flow::ProbeTiming};
use ozzy_runtime::{
    replica_actor::{
        ActorConfig, ActorIds, LocalActor, LocalActorConfig, PartitionActor, ProposalSubmitter,
        ReplicaActor, ScheduledReplica, SyncBatchTarget,
    },
    replica_journal::{InstallationConfig, OwnedConfig, ProposalBuffer, ShardJournalConfig},
    replica_transport::QueueLimits,
};
use std::{collections::BTreeMap, time::Duration};

/// Quiet time before a partition with no write in flight publishes `DURABLE`.
/// Votes and confirmations never wait for it.
const EVIDENCE_QUIET: Duration = Duration::from_millis(20);

/// How long a lagging backup waits for a PREPARE to carry the commit before
/// the primary sends it a COMMIT alone. Replies and reads never wait for it.
const COMMIT_WAIT: Duration = Duration::from_millis(10);

/// Native per-partition work bounds. Shared shard memory admission bounds
/// aggregate live work. Replicated session entries are filled
/// from independently established broker links when the actor is constructed.
#[derive(Debug, Clone)]
pub enum ActorSettings {
    /// Single-broker actor settings with a local durability boundary.
    Local(LocalActorConfig),
    /// Fixed-three actor settings preserving their configured quorum policy.
    Replicated {
        /// Exclusive application-shard journal state.
        journal: ShardJournalConfig,
        /// Per-partition replication authority, timing, and work bounds.
        actor: Box<ActorConfig>,
    },
}

/// Shard-local actor and the bounded proposal resources used by native services.
/// Construction starts no task, socket, journal worker, or device worker.
#[derive(Debug)]
pub struct StartedPartition {
    /// Persistent cluster namespace.
    pub cluster: uuid::Uuid,
    /// Exact local journal directory and application owner.
    pub placement: PartitionPlacement,
    /// Partition record namespace, independent of election view.
    pub incarnation: PartitionIncarnation,
    /// Shard-owned partition actor and its policy state.
    pub actor: PartitionActor,
    /// Startup-registered proposal submission lane.
    pub proposal: ProposalSubmitter,
    /// Bounded reusable proposal arena owned by this partition service.
    pub buffer: ProposalBuffer,
}

impl StartedPartition {
    /// Prepare the configured partition in this service's empty proposal lease.
    /// Submit when local authority allows writes, then await the normal proposal
    /// result. Repeating after restart or an uncertain reply does not create a
    /// second operation. Changed retention policy becomes a confirmed policy operation.
    pub fn prepare_partition(&mut self) -> Result<(), StartupError> {
        prepare_partition(
            &mut self.buffer,
            self.cluster,
            &self.placement,
            self.incarnation,
        )
    }
}

pub(crate) fn prepare_partition(
    buffer: &mut ProposalBuffer,
    cluster: uuid::Uuid,
    placement: &PartitionPlacement,
    incarnation: PartitionIncarnation,
) -> Result<(), StartupError> {
    use ozzy_journal::operation::{CreatePartition, RetentionPolicy};
    use ozzy_proto::{OwnerEpoch, PartitionId};
    buffer
        .prepare_partition(CreatePartition {
            partition: incarnation,
            stream: &cluster.hyphenated().to_string(),
            topic: &placement.topic,
            partition_id: PartitionId::new(placement.partition),
            owner_epoch: OwnerEpoch::INITIAL,
            delay_max_millis: placement.delay.and_then(TopicDelay::max_millis),
            dedup_window_millis: placement
                .deduplication
                .and_then(|policy| std::num::NonZeroU64::new(policy.window_millis)),
            retention: RetentionPolicy {
                max_age_millis: placement
                    .retention
                    .max_age_secs
                    .and_then(|seconds| seconds.checked_mul(1000))
                    .and_then(std::num::NonZeroU64::new),
                max_bytes: placement
                    .retention
                    .max_bytes
                    .and_then(std::num::NonZeroU64::new),
            },
        })
        .map_err(|source| StartupError::Journal {
            path: placement.directory.clone(),
            source,
        })
}

impl ActorSettings {
    pub(crate) fn new(
        checked: &CheckedConfig,
        placement: &PartitionPlacement,
        config: &JournalConfig,
        sharers: usize,
    ) -> Result<Self, StartupError> {
        let journal = ShardJournalConfig::default();
        // Unlimited retention still sweeps idle producer sessions, once per
        // sixteenth of their expiry.
        let retention_interval = Some(
            if placement.retention.max_age_secs.is_some() || placement.retention.max_bytes.is_some()
            {
                Duration::from_secs(1)
            } else {
                Duration::from_secs(placement.producer_idle_secs / 16).max(Duration::from_secs(1))
            },
        );
        let config = match config {
            JournalConfig::Replicated(config) => config,
            JournalConfig::Local(config) => {
                return Ok(Self::Local(LocalActorConfig {
                    retention_interval,
                    journal,
                    proposal_lanes: 4,
                    proposal_capacity: config.append_limits.max_operations,
                    turn_steps: 16,
                    evidence_quiet: EVIDENCE_QUIET,
                }));
            }
        };
        let pipeline = config.append_limits;
        let replay_cache = replay_cache_limits(checked, placement, pipeline, sharers)?;
        let transfer = common_transfer(checked, pipeline)?;
        let data = data_queue(transfer)?;
        let installation = installation_config(config)?;
        Ok(Self::Replicated {
            journal,
            actor: Box::new(ActorConfig {
                retention_interval,
                sessions: [LinkSessionId::from_bytes([0; 16]); 3],
                timing: Timing {
                    heartbeat: Duration::from_millis(100),
                    retransmit: Duration::from_millis(100),
                    primary_timeout: Duration::from_secs(1),
                    election_timeout: Duration::from_secs(2),
                    max_election_timeout: Duration::from_secs(8),
                },
                flow_probe: ProbeTiming {
                    initial: Duration::from_millis(10),
                    maximum: Duration::from_millis(100),
                },
                pipeline,
                replay_cache,
                transfer,
                sync_batch_target: SyncBatchTarget::half_window(pipeline),
                evidence_quiet: EVIDENCE_QUIET,
                proposal_lanes: 4,
                proposal_capacity: pipeline.max_operations,
                control: QueueLimits {
                    messages: 8,
                    bytes: 8192,
                    message_bytes: 1024,
                },
                data,
                installation,
                commit_wait: COMMIT_WAIT,
            }),
        })
    }
}

/// The replica transfer every broker can carry. Every broker reads the same
/// document, so a common packet profile must fit even the smallest shard
/// budget, independent of local CPU count or partition placement. Shard-local
/// pipeline sizes can still differ.
fn common_transfer(
    checked: &CheckedConfig,
    pipeline: PipelineLimits,
) -> Result<PipelineLimits, StartupError> {
    let operations = checked
        .deployment
        .deployment()
        .brokers
        .values()
        .flat_map(|broker| &broker.topology.shards)
        .map(|shard| shard.budget.append_slots)
        .fold(64, usize::min);
    if operations == 0 || operations > pipeline.max_operations {
        return Err(StartupError::Runtime(
            "common replica transfer exceeds local pipeline".into(),
        ));
    }
    Ok(PipelineLimits {
        max_operations: operations,
        max_body_bytes: pipeline.max_body_bytes,
    })
}

/// Replica data queue bounds: four messages of one full transfer each.
fn data_queue(transfer: PipelineLimits) -> Result<QueueLimits, StartupError> {
    let message_bytes = ozzy_replication::wire::WireLimits::for_transfer(
        transfer.max_operations,
        transfer.max_body_bytes,
    )
    .and_then(ozzy_replication::wire::WireLimits::message_bytes)
    .ok_or_else(|| StartupError::Runtime("replica packet bound overflow".into()))?;
    let bytes = message_bytes
        .checked_mul(4)
        .ok_or_else(|| StartupError::Runtime("replica queue bound overflow".into()))?;
    Ok(QueueLimits {
        messages: 4,
        bytes,
        message_bytes,
    })
}

/// Snapshot installation bounds: a full segment directory of staged segments.
fn installation_config(config: &OwnedConfig) -> Result<InstallationConfig, StartupError> {
    let segment_capacity = config.limits.io.max_segment_bytes;
    let max_staged_bytes = segment_capacity
        .checked_mul(config.limits.metadata.max_segments as u64)
        .ok_or_else(|| StartupError::Runtime("replica installation bound overflow".into()))?;
    Ok(InstallationConfig {
        segment_capacity,
        body_encoding: ozzy_journal_segment::BodyEncoding::Raw,
        max_staged_bytes,
        max_orphan_probes: 16,
    })
}

fn replay_cache_limits(
    checked: &CheckedConfig,
    placement: &PartitionPlacement,
    pipeline: PipelineLimits,
    partitions_on_shard: usize,
) -> Result<PipelineLimits, StartupError> {
    let shard = checked
        .plan
        .shards
        .iter()
        .find(|shard| shard.id == placement.shard)
        .ok_or_else(|| StartupError::Runtime("partition has no application shard".into()))?;
    if partitions_on_shard == 0 {
        return Err(StartupError::Runtime(
            "partition has no shard placement".into(),
        ));
    }
    let cache_share = usize::try_from(shard.budget.resident_bytes / 8 / partitions_on_shard as u64)
        .unwrap_or(usize::MAX);
    // The existing pipeline bound stays intact. Extra replay capacity uses at
    // most one eighth of the shard's resident budget across its partitions,
    // leaving data-owner capacity for intake, persistence, and reader repair.
    let body_bytes = pipeline
        .max_body_bytes
        .saturating_mul(8)
        .min(pipeline.max_body_bytes.max(cache_share))
        .min(u32::MAX as usize);
    Ok(PipelineLimits {
        max_operations: pipeline.max_operations,
        max_body_bytes: body_bytes,
    })
}

impl OpenedPartition {
    /// Supply the evidence, if any, that this copy stopped cleanly as the
    /// primary of its view. The caller removed it from the disk first.
    #[must_use]
    pub fn stopped_cleanly(mut self, stop: Option<ozzy_replication::driver::CleanStop>) -> Self {
        if let (Some(stop), PartitionAuthority::Replicated(startup)) = (stop, &mut self.authority) {
            startup.clean_stop(stop);
        }
        self
    }

    /// Construct on the assigned shard after journal startup. Sessions come
    /// from the broker's established link table, never incoming packet claims.
    /// Absent brokers remain unbound; startup does not wait for their links.
    /// Recovered replicated journals still elect a leader before serving writes.
    /// Memory is the shard's shared data owner; empty leases reserve no payload.
    /// Deterministic harnesses inject both IDs and record timestamps.
    /// Normal followers retain within their local bounds. The shard binds
    /// their payload allocator before serving and provides bounded PUB/PEER intake.
    pub fn into_actor<T: Into<ozzy_runtime::replica_journal::ClockReading>>(
        mut self,
        memory: &ozzy_runtime::memory::Owner,
        sessions: &BTreeMap<NodeId, LinkSessionId>,
        ids: ActorIds,
        timestamp: impl Fn() -> T + 'static,
    ) -> Result<StartedPartition, StartupError> {
        self.journal
            .bind_append_memory(memory)
            .map_err(|source| StartupError::Journal {
                path: self.placement.directory.clone(),
                source,
            })?;
        self.start_actor(sessions, ids, timestamp)
    }

    fn start_actor<T: Into<ozzy_runtime::replica_journal::ClockReading>>(
        self,
        sessions: &BTreeMap<NodeId, LinkSessionId>,
        ids: ActorIds,
        timestamp: impl Fn() -> T + 'static,
    ) -> Result<StartedPartition, StartupError> {
        let error = |reason: String| {
            StartupError::Runtime(format!(
                "partition {}/{}: {reason}",
                self.placement.topic, self.placement.partition
            ))
        };
        let (actor, proposal, buffer) = match (self.authority, self.actors) {
            (PartitionAuthority::Local(driver), ActorSettings::Local(config)) => {
                let mut actor = LocalActor::new(self.journal, driver, config, timestamp)
                    .map_err(|failure| error(failure.to_string()))?;
                let buffer = actor
                    .lease_proposal_buffer()
                    .map_err(|failure| error(failure.to_string()))?;
                let proposal = actor
                    .take_submitter()
                    .ok_or_else(|| error("partition proposal lane already taken".into()))?;
                (PartitionActor::Local(Box::new(actor)), proposal, buffer)
            }
            (
                PartitionAuthority::Replicated(startup),
                ActorSettings::Replicated { journal, mut actor },
            ) => {
                actor.sessions = [LinkSessionId::from_bytes([0; 16]); 3];
                for (slot, peer) in startup.configuration().voters().iter().enumerate() {
                    if *peer != startup.local()
                        && let Some(session) = sessions.get(peer)
                    {
                        if session.as_bytes() == &[0; 16] {
                            return Err(error("zero established broker session".into()));
                        }
                        actor.sessions[slot] = *session;
                    }
                }
                let journal = self
                    .journal
                    .into_shard_journal(journal, timestamp)
                    .map_err(|failure| error(failure.to_string()))?;
                let mut actor = ReplicaActor::new_with_ids(journal, startup, *actor, ids)
                    .map_err(|failure| error(failure.to_string()))?;
                actor.enable_recovery();
                let buffer = actor
                    .lease_proposal_buffer()
                    .map_err(|failure| error(failure.to_string()))?;
                let proposal = actor
                    .take_submitter()
                    .ok_or_else(|| error("partition proposal lane already taken".into()))?;
                let actor =
                    ScheduledReplica::new(actor).map_err(|failure| error(failure.to_string()))?;
                (PartitionActor::Replicated(actor), proposal, buffer)
            }
            _ => return Err(error("partition mode differs from actor settings".into())),
        };
        Ok(StartedPartition {
            cluster: self.cluster,
            placement: self.placement,
            incarnation: self.incarnation,
            actor,
            proposal,
            buffer,
        })
    }
}
