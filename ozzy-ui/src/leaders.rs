//! Which broker leads which partition, and how to change it: empty a broker
//! before maintenance, spread the leaders again after it.

use crate::{
    cluster::{Cluster, Member},
    health::BEHIND,
    model::{Behind, PartitionRow},
};
use ozzy_proto::{GroupId, NodeId, admin::Request};
use std::collections::BTreeMap;

/// One partition whose leader is to change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Step {
    /// `topic/partition`.
    pub(crate) partition: String,
    pub(crate) group: GroupId,
    /// The position of the leader among the watched brokers.
    pub(crate) from: usize,
    pub(crate) to: NodeId,
}

impl Step {
    /// What to ask the leader.
    pub(crate) const fn request(&self) -> Request {
        Request::MoveLeader {
            group: self.group,
            to: self.to,
        }
    }
}

/// A partition with a leader.
#[derive(Debug)]
struct Seat {
    partition: String,
    group: GroupId,
    /// The position of its leader now, if the console watches that broker.
    from: Option<usize>,
    /// Who is to lead it.
    leader: NodeId,
    /// The brokers whose copy is up to date, the leader's among them.
    copies: Vec<NodeId>,
}

impl Seat {
    fn others(&self) -> impl Iterator<Item = NodeId> + '_ {
        let copies = self.copies.iter().copied();
        copies.filter(|copy| *copy != self.leader)
    }
}

/// The leaders of a deployment as they are, and as they are to be.
#[derive(Debug)]
pub(crate) struct Leaders {
    seats: Vec<Seat>,
    /// How many partitions each broker is to lead.
    led: BTreeMap<NodeId, usize>,
}

impl Leaders {
    pub(crate) fn new(cluster: &Cluster) -> Self {
        let rows = cluster.partitions();
        let seats: Vec<_> = rows.iter().filter_map(|row| seat(cluster, row)).collect();
        let mut led: BTreeMap<_, _> = cluster.brokers().iter().map(|(_, id)| (*id, 0)).collect();
        for seat in &seats {
            *led.entry(seat.leader).or_default() += 1;
        }
        Self { seats, led }
    }

    /// The ways to move the leader of `group` alone, to the broker that
    /// leads fewest first.
    pub(crate) fn choices(&self, group: GroupId) -> Vec<Step> {
        let seat = self.seats.iter().find(|seat| seat.group == group);
        let step = |seat: &Seat, to| {
            Some(Step {
                partition: seat.partition.clone(),
                group,
                from: seat.from?,
                to,
            })
        };
        let steps = seat.iter().flat_map(|seat| {
            let others = seat.others();
            others.filter_map(|to| step(seat, to))
        });
        let mut steps: Vec<_> = steps.collect();
        steps.sort_by_key(|step| self.leads(step.to));
        steps
    }

    /// Have the other brokers lead all that `broker` leads. Returns the
    /// partitions that no other broker can lead now.
    pub(crate) fn drain(&mut self, broker: NodeId) -> Vec<String> {
        let mut stuck = Vec::new();
        for index in 0..self.seats.len() {
            let seat = &self.seats[index];
            if seat.leader != broker {
                continue;
            }
            let others = seat.others().filter(|_| seat.from.is_some());
            match others.min_by_key(|other| self.leads(*other)) {
                Some(to) => self.lead(index, to),
                None => stuck.push(seat.partition.clone()),
            }
        }
        stuck
    }

    /// Have every broker lead as many partitions as the others, as far as
    /// their copies allow.
    pub(crate) fn balance(&mut self) {
        loop {
            let this = &*self;
            let seats = this.seats.iter().enumerate();
            let seats = seats.filter(|(_, seat)| seat.from.is_some());
            let moves = seats.flat_map(|(index, seat)| {
                let from = this.leads(seat.leader);
                let gain = move |to| from.saturating_sub(this.leads(to));
                seat.others().map(move |to| (gain(to), index, to))
            });
            // One less would only swap the two brokers.
            match moves.max_by_key(|(gain, ..)| *gain) {
                Some((2.., index, to)) => self.lead(index, to),
                _ => return,
            }
        }
    }

    /// What it takes: each partition whose leader is to change.
    pub(crate) fn steps(&self, cluster: &Cluster) -> Vec<Step> {
        let step = |seat: &Seat| {
            let from = seat.from?;
            (cluster.members[from].id() != Some(seat.leader)).then(|| Step {
                partition: seat.partition.clone(),
                group: seat.group,
                from,
                to: seat.leader,
            })
        };
        self.seats.iter().filter_map(step).collect()
    }

    fn leads(&self, broker: NodeId) -> usize {
        self.led.get(&broker).copied().unwrap_or(0)
    }

    fn lead(&mut self, seat: usize, to: NodeId) {
        let from = std::mem::replace(&mut self.seats[seat].leader, to);
        *self.led.entry(from).or_default() -= 1;
        *self.led.entry(to).or_default() += 1;
    }
}

fn seat(cluster: &Cluster, row: &PartitionRow<'_>) -> Option<Seat> {
    let leader = row.leader()?;
    let led = |member: &Member| member.id() == Some(leader);
    let from = cluster.members.iter().position(led);
    let links = from.and_then(|from| cluster.members[from].facts.connections.as_ref());
    let linked = |id: NodeId| {
        let mut links = links.iter().flat_map(|links| &links.brokers);
        links.all(|(broker, up)| *broker != id || *up)
    };
    let current = |id: &NodeId| match Cluster::behind(row, *id) {
        Behind::Leader => true,
        Behind::Ops(behind) => behind < BEHIND && linked(*id),
        Behind::Unknown => false,
    };
    // The leader names the other copies.
    let best = row.best()?;
    let followers = best.status.followers.iter().map(|(id, _)| *id);
    let copies = followers.chain([leader]).filter(current);
    Some(Seat {
        partition: row.label(),
        group: row.group,
        from,
        leader,
        copies: copies.collect(),
    })
}
