//! Rows the screens show, joined from the replies of every watched broker.

use crate::facts::Facts;
#[cfg(feature = "terminal")]
use crate::health::BEHIND;
use ozzy_proto::{
    ConsumerGroupId, GroupId, NodeId,
    admin::{
        CheckpointWait, ClientRow, GroupCursor, GroupStatus, PartitionLog, PartitionName,
        PartitionState, PartitionStatus,
    },
};

/// How far one broker is behind on a partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Behind {
    /// The broker leads the partition.
    Leader,
    /// Operations behind: a follower's acknowledgment behind the leader's
    /// accepted operation, or its own log behind the leader's commit.
    Ops(u64),
    /// No watched broker knows, for example during an election.
    Unknown,
}

/// One broker's copy of a partition, as that broker reports it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Replica<'a> {
    pub(crate) facts: &'a Facts,
    pub(crate) status: &'a PartitionStatus,
}

impl Replica<'_> {
    pub(crate) fn broker(&self) -> Option<NodeId> {
        self.facts.broker.as_ref().map(|broker| broker.id)
    }

    /// What keeps this copy from catching up.
    pub(crate) fn waits(&self) -> Option<CheckpointWait> {
        match self.status.state {
            PartitionState::CatchingUp(wait) => wait,
            _ => None,
        }
    }

    /// How many of this copy's segments are not what was written.
    pub(crate) fn damaged_segments(&self) -> u32 {
        let log = self.status.log.as_ref();
        log.map_or(0, |log| log.damaged_segments)
    }

    /// Whether the broker reports that it leads.
    pub(crate) fn leads(&self) -> bool {
        self.status.state == PartitionState::Local
            || self.status.state == PartitionState::Normal
                && self.status.leader.is_some()
                && self.status.leader == self.broker()
    }
}

/// One partition of the deployment. Its name is missing before the broker
/// facts arrive, its replicas while their shards do not answer.
#[derive(Debug)]
pub(crate) struct PartitionRow<'a> {
    pub(crate) group: GroupId,
    pub(crate) name: Option<&'a PartitionName>,
    pub(crate) replicas: Vec<Replica<'a>>,
}

impl<'a> PartitionRow<'a> {
    pub(crate) const fn new(group: GroupId) -> Self {
        Self {
            group,
            name: None,
            replicas: Vec::new(),
        }
    }

    /// The replica that knows most: the leader's, or the one of the latest
    /// view that is furthest on. One that elects or catches up knows least, and
    /// an election is the later news of the two.
    pub(crate) fn best(&self) -> Option<Replica<'a>> {
        let knowledge = |replica: &&Replica<'_>| {
            let status = replica.status;
            let settled = match status.state {
                PartitionState::Local | PartitionState::Normal => (true, status.view, true),
                PartitionState::Electing => (false, status.view, true),
                PartitionState::CatchingUp(_) => (false, status.view, false),
            };
            (settled, replica.leads(), status.committed)
        };
        self.replicas.iter().max_by_key(knowledge).copied()
    }

    pub(crate) fn leader(&self) -> Option<NodeId> {
        self.best()?.status.leader
    }

    /// Whether no broker leads it, as far as its replicas say.
    pub(crate) fn leaderless(&self) -> bool {
        self.best().is_some_and(|best| match best.status.state {
            PartitionState::Local => false,
            PartitionState::Normal | PartitionState::CatchingUp(_) => best.status.leader.is_none(),
            PartitionState::Electing => true,
        })
    }

    /// Whether only copies that catch up report it. They do not know whether
    /// the others serve it.
    pub(crate) fn hearsay(&self) -> bool {
        let best = self.best().map(|best| best.status.state);
        matches!(best, Some(PartitionState::CatchingUp(_)))
    }

    /// Whether some replica serves clients.
    pub(crate) fn serves(&self) -> bool {
        self.replicas.iter().any(|replica| replica.status.ready)
    }

    /// The committed records and groups, from the best replica that has them.
    pub(crate) fn log(&self) -> Option<(&'a PartitionLog, Replica<'a>)> {
        let shown = |replica: Replica<'a>| Some((replica.status.log.as_ref()?, replica));
        self.best().and_then(shown).or_else(|| {
            let others = self.replicas.iter().copied().filter_map(shown);
            others.max_by_key(|(_, replica)| replica.status.committed)
        })
    }

    /// Whether [`Self::log`] has what any replica knows to be committed. The
    /// copy of a broker that catches up shows old offsets.
    #[cfg(feature = "terminal")]
    pub(crate) fn current(&self) -> bool {
        let Some((best, (_, shown))) = self.best().zip(self.log()) else {
            return false;
        };
        let committed = shown.status.committed;
        let missing = best.status.leader_commit.saturating_sub(committed);
        committed >= best.status.committed && (shown.leads() || missing < BEHIND)
    }

    /// Records per second.
    pub(crate) fn records(&self) -> Option<f64> {
        let (_, replica) = self.log()?;
        replica.facts.records(self.group)
    }

    /// Committed operations per second.
    pub(crate) fn operations(&self) -> Option<f64> {
        self.best()?.facts.operations(self.group)
    }

    /// `topic/partition`, or the group ID before the broker facts arrive.
    pub(crate) fn label(&self) -> String {
        self.name.map_or_else(
            || self.group.to_string(),
            |name| format!("{}/{}", name.topic, name.partition),
        )
    }

    /// Named partitions by topic and number, then the others.
    pub(crate) fn order(&self) -> impl Ord + use<'a> {
        let name = self.name.map(|name| (name.topic.as_str(), name.partition));
        (name.is_none(), name, self.group)
    }
}

/// One consumer group: its plan from the coordinator partition and its
/// cursors from the partitions it reads. The plan is missing while the
/// coordinator's journal has not answered.
#[derive(Debug)]
pub(crate) struct GroupRow<'a> {
    pub(crate) id: ConsumerGroupId,
    /// `topic/name`, or the ID without a plan.
    pub(crate) label: String,
    /// The topic, known with the plan.
    pub(crate) topic: Option<&'a str>,
    pub(crate) status: Option<&'a GroupStatus>,
    pub(crate) cursors: Vec<CursorRow<'a>>,
}

impl GroupRow<'_> {
    pub(crate) fn new(id: ConsumerGroupId) -> Self {
        Self {
            id,
            label: id.to_string(),
            topic: None,
            status: None,
            cursors: Vec::new(),
        }
    }

    pub(crate) fn members(&self) -> usize {
        self.status.map_or(0, |status| status.members.len())
    }

    /// Whether client `node` is a member.
    pub(crate) fn has(&self, node: NodeId) -> bool {
        let mut members = self.status.iter().flat_map(|status| &status.members);
        members.any(|(_, client)| *client == node)
    }

    /// Records the group has not committed, over every partition with a
    /// cursor.
    pub(crate) fn lag(&self) -> u64 {
        self.cursors.iter().filter_map(CursorRow::lag).sum()
    }

    /// Records per second the group commits.
    pub(crate) fn progress(&self) -> Option<f64> {
        let rates = self.cursors.iter().filter_map(|cursor| cursor.progress);
        rates.reduce(|sum, rate| sum + rate)
    }

    /// Records per second the lag grows, or shrinks when negative.
    pub(crate) fn trend(&self) -> Option<f64> {
        let trends = self.cursors.iter().filter_map(CursorRow::trend);
        trends.reduce(|sum, trend| sum + trend)
    }
}

/// One client, and the brokers it is connected to.
#[derive(Debug)]
pub(crate) struct ClientLinks<'a> {
    /// What the broker says that it has been connected to for longest.
    pub(crate) row: &'a ClientRow,
    pub(crate) brokers: Vec<&'a str>,
}

impl<'a> ClientLinks<'a> {
    pub(crate) const fn new(row: &'a ClientRow) -> Self {
        Self {
            row,
            brokers: Vec::new(),
        }
    }

    /// It is connected to `broker` as well, which says `row`.
    pub(crate) fn add(&mut self, broker: &'a str, row: &'a ClientRow) {
        self.brokers.push(broker);
        if row.connected_ms > self.row.connected_ms {
            self.row = row;
        }
    }

    pub(crate) fn address(&self) -> String {
        let address = self.row.address;
        address.map_or_else(|| "local".into(), |address| address.to_string())
    }

    pub(crate) const fn does(&self) -> &'static str {
        match (self.row.produces, self.row.consumes) {
            (true, true) => "writes, reads",
            (true, false) => "writes",
            (false, true) => "reads",
            (false, false) => "",
        }
    }
}

/// A group's cursor on one partition.
#[derive(Debug)]
pub(crate) struct CursorRow<'a> {
    pub(crate) partition: String,
    pub(crate) cursor: &'a GroupCursor,
    /// The earliest record the partition still has.
    pub(crate) first_offset: u64,
    /// The partition's next record offset.
    pub(crate) next_offset: u64,
    /// Records per second the partition gets.
    pub(crate) records: Option<f64>,
    /// Records per second the group commits.
    pub(crate) progress: Option<f64>,
}

impl CursorRow<'_> {
    /// Records not yet committed by the group.
    pub(crate) fn lag(&self) -> Option<u64> {
        let offset = self.cursor.offset?;
        Some(self.next_offset.saturating_sub(offset))
    }

    /// Records retention deleted before the group committed them.
    pub(crate) fn missed(&self) -> u64 {
        let offset = self.cursor.offset.unwrap_or(self.first_offset);
        self.first_offset.saturating_sub(offset)
    }

    fn trend(&self) -> Option<f64> {
        self.cursor.offset?;
        Some(self.records? - self.progress?)
    }
}

/// Totals over partitions.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Summary {
    pub(crate) records: f64,
    /// Segment bytes of one copy each.
    pub(crate) bytes: u64,
}

impl Summary {
    pub(crate) fn add(&mut self, row: &PartitionRow<'_>) {
        self.records += row.records().unwrap_or(0.0);
        self.bytes += row.log().map_or(0, |(log, _)| log.segment_bytes);
    }
}

/// Totals over the copies one broker has.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Copies {
    pub(crate) partitions: usize,
    /// Those that serve clients.
    pub(crate) ready: usize,
    /// Those with a journal action outstanding.
    pub(crate) disk_pending: usize,
    /// Accepted and not applied yet.
    pub(crate) pending_operations: u64,
    pub(crate) pending_bytes: u64,
    pub(crate) segment_bytes: u64,
    /// Removed by cleanup since each copy opened.
    pub(crate) reclaimed_bytes: u64,
}

impl Copies {
    pub(crate) fn of(facts: &Facts) -> Self {
        let mut copies = Self::default();
        for status in facts.statuses() {
            copies.partitions += 1;
            copies.ready += usize::from(status.ready);
            copies.disk_pending += usize::from(status.disk_pending);
            copies.pending_operations += status.pending_operations;
            copies.pending_bytes += status.pending_body_bytes;
            copies.segment_bytes += status.log.as_ref().map_or(0, |log| log.segment_bytes);
            copies.reclaimed_bytes += status.reclaimed_bytes;
        }
        copies
    }
}
