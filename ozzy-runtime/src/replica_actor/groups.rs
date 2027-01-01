//! Consumer-group coordination on the partition that owns a group's plans.
//!
//! The service answers membership requests from the committed image, proposes
//! plan revisions through the actor's ordinary journal pipeline, and tracks
//! heartbeats, owned sources, and drain deadlines in volatile state. Members
//! relay committed targets to sources themselves; nothing here contacts another
//! partition. Losing leadership discards every observation.

mod proposals;
mod requests;
mod state;

use super::deadline::Earliest;
use super::{NativeIntakeError, PendingProposal, ProposalSubmitter};
use crate::replica_journal::ProposalBuffer;
use crate::scratch::Scratch;
use omq_tokio::Message;
use ozzy_proto::{
    ConsumerGroupId, EnvelopeLimits, GroupId, LinkSessionId, NodeId, Opcode, PartitionIncarnation,
    group,
};
use ozzy_replication::Scope;
use state::GroupState;
use std::{
    collections::{BTreeMap, VecDeque},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

/// Topic shape every coordinator of that topic shares. A topic that gets more
/// partitions gets a new one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicTopology {
    /// Persisted partitioner seed; group names select coordinators with it.
    pub seed: u64,
    /// How many partitions coordinate groups: those the topic was created
    /// with. A group stays with its coordinator when the topic gets more.
    pub coordinators: u32,
    /// Every partition by number.
    pub partitions: Vec<PartitionIncarnation>,
}

/// Fixed per-partition coordinator resources. Every partition can coordinate
/// the groups whose names select it; the SDK and broker agree on that choice.
#[derive(Debug, Clone)]
pub struct GroupCoordinatorConfig {
    /// Broker process identity.
    pub local: NodeId,
    /// Immutable partition group.
    pub group: GroupId,
    /// Immutable partition incarnation.
    pub partition: PartitionIncarnation,
    /// Numeric partition within the topic.
    pub number: u32,
    /// Shared topic shape.
    pub topology: Arc<TopicTopology>,
    /// Negotiated frame bounds for decoding requests.
    pub limits: EnvelopeLimits,
    /// Replies queued for the shared reply path; further requests wait.
    pub requests: usize,
    /// Plan proposals in flight across groups; each holds one arena.
    pub plans: usize,
    /// Members one group may hold; later joins wait for capacity.
    pub max_members: usize,
    /// Groups this coordinator tracks at once: those a member joined or
    /// heartbeat since it took the lead. A join of a further group waits
    /// for capacity. The journal bounds committed groups separately.
    pub max_groups: usize,
    /// Members without a heartbeat for this long leave the next plan.
    pub membership_timeout: Duration,
    /// A moved source becomes activatable this long after its plan committed,
    /// even if the prior instance never reported releasing it.
    pub drain_deadline: Duration,
}

impl GroupCoordinatorConfig {
    /// The partition that coordinates the group `name`.
    fn coordinator(&self, name: &str) -> u32 {
        let TopicTopology {
            seed, coordinators, ..
        } = *self.topology;
        crate::topic_metadata::coordinator_number(name, seed, coordinators as usize)
    }

    /// Canonical body bytes of the largest plan this coordinator may propose.
    pub fn plan_bytes(&self) -> usize {
        group::plan_bytes(self.max_members, self.topology.partitions.len())
    }

    fn validate(&self) -> Result<(), NativeIntakeError> {
        let count = self.topology.partitions.len();
        if self.local.as_bytes() == &[0; 16]
            || self.group.as_bytes() == &[0; 16]
            || self.partition.as_bytes() == &[0; 16]
            || count == 0
            || count > group::MAX_PARTITIONS
            || self.topology.partitions.get(self.number as usize) != Some(&self.partition)
            || !(1..=count).contains(&(self.topology.coordinators as usize))
            || self.requests == 0
            || self.plans == 0
            || self.max_members == 0
            || self.max_groups == 0
            || self.max_members > group::MAX_MEMBERS
            || self.membership_timeout.is_zero()
            || self.drain_deadline.is_zero()
            || self.limits.max_metadata_bytes < group::JOINED_FIXED_BYTES
        {
            return Err(NativeIntakeError::Configuration);
        }
        Ok(())
    }
}

struct PlanProposal {
    name: String,
    pending: Pin<Box<PendingProposal>>,
}

struct DeleteProposal {
    name: String,
    group: ConsumerGroupId,
    requester: requests::Requester,
    pending: Pin<Box<PendingProposal>>,
}

struct Reply {
    peer: NodeId,
    session: LinkSessionId,
    frame: Message,
}

/// One partition's coordinator adapter. It owns no socket, timer, or
/// authority; poll it beside the partition actor on its shard.
pub struct GroupCoordinator {
    config: GroupCoordinatorConfig,
    /// Bytes one plan may take.
    plan_limit: usize,
    submitter: ProposalSubmitter,
    /// Idle arenas. Each plan on its way has one.
    arenas: Vec<ProposalBuffer>,
    /// Plans and deletions that are not committed yet.
    proposals: Vec<PlanProposal>,
    deletions: Vec<DeleteProposal>,
    /// The groups with members, by name.
    groups: BTreeMap<String, GroupState>,
    /// Answers that the socket has not taken yet.
    replies: VecDeque<Reply>,
    metadata: Scratch,
    /// The view that `groups` was learned in. A later one begins empty.
    scope: Option<Scope>,
}

impl std::fmt::Debug for GroupCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupCoordinator")
            .field("partition", &self.config.partition)
            .field("groups", &self.groups.len())
            .field("proposals", &self.proposals.len())
            .finish_non_exhaustive()
    }
}

impl GroupCoordinator {
    /// Take the proposal lane and exactly `config.plans` empty arenas of at
    /// least `config.plan_bytes()` before transferring the actor. They also
    /// bound the plans once the topic gets more partitions, which need more.
    pub fn new(
        config: GroupCoordinatorConfig,
        submitter: ProposalSubmitter,
        arenas: Vec<ProposalBuffer>,
    ) -> Result<Self, NativeIntakeError> {
        config.validate()?;
        if arenas.len() != config.plans
            || arenas.iter().any(|arena| {
                !arena.is_empty() || arena.limits().max_body_bytes < config.plan_bytes()
            })
        {
            return Err(NativeIntakeError::Configuration);
        }
        let limits = arenas.iter().map(|arena| arena.limits().max_body_bytes);
        Ok(Self {
            metadata: Scratch::new(config.limits.max_metadata_bytes),
            plan_limit: limits.min().unwrap_or(0),
            config,
            submitter,
            arenas,
            proposals: Vec::new(),
            deletions: Vec::new(),
            groups: BTreeMap::new(),
            replies: VecDeque::new(),
            scope: None,
        })
    }

    /// The topic has the partitions of `topology` now. Every group with a
    /// live member gets a plan that names them.
    pub(super) fn grow(&mut self, topology: Arc<TopicTopology>) {
        let partitions = topology.partitions.len();
        if partitions > self.config.topology.partitions.len() {
            let members = group::max_members(self.plan_limit, partitions);
            self.config.max_members = self.config.max_members.min(members);
            self.config.topology = topology;
        }
    }

    /// Whether this command belongs to the coordinator rather than native intake.
    pub fn supports(message: &Message) -> bool {
        message.len() == 4
            && message.part_slice(1).is_some_and(|header| {
                header.get(5).is_some_and(|&opcode| {
                    [Opcode::GroupJoin, Opcode::GroupInspect, Opcode::GroupDelete]
                        .iter()
                        .any(|candidate| *candidate as u8 == opcode)
                })
            })
    }

    /// The earliest member expiry or drain deadline among this leader's groups.
    pub(super) fn next_deadline(&self, now: Duration) -> Option<Duration> {
        self.groups
            .values()
            .fold(Earliest::after(now), |next, group| {
                group.deadlines(
                    next,
                    self.config.membership_timeout,
                    self.config.drain_deadline,
                )
            })
            .get()
    }

    pub(super) fn identity(&self) -> (GroupId, NodeId) {
        (self.config.group, self.config.local)
    }

    fn observe_scope(&mut self, scope: Scope) {
        if self.scope != Some(scope) {
            self.scope = Some(scope);
            self.groups.clear();
        }
    }
}
