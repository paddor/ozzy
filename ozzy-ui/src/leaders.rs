//! Which broker leads which partition, and how to change it: empty a broker
//! before maintenance, spread the leaders again after it.

use crate::{
    cluster::{Cluster, Link, Member},
    format,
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

/// Why a broker cannot lead a partition now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Obstacle {
    /// Only the leader hands a partition over, and it is not connected.
    Leader,
    /// The leader has no link to the broker.
    Cut,
    /// The copy has too much to catch up with.
    Late,
    /// Nobody says how far the copy is.
    Unknown,
}

impl Obstacle {
    /// What keeps a broker from leading `partitions`.
    fn says(self, partitions: &[String]) -> String {
        let partitions = format::some(partitions);
        let behind = format::count(BEHIND);
        match self {
            Self::Leader => format!("the leader of {partitions} is not connected here"),
            Self::Cut => format!("it has no link to the leader of {partitions}"),
            Self::Late => {
                format!("its copies of {partitions} are {behind} operations behind or more")
            }
            Self::Unknown => format!("nobody says how far its copies of {partitions} are"),
        }
    }
}

/// A partition with a leader.
#[derive(Debug)]
struct Seat {
    partition: String,
    group: GroupId,
    /// The position of its leader now, if that broker is connected.
    from: Option<usize>,
    /// Who is to lead it.
    leader: NodeId,
    /// Every broker, with what keeps it from leading.
    copies: Vec<(NodeId, Option<Obstacle>)>,
}

impl Seat {
    /// The others that can lead it.
    fn others(&self) -> impl Iterator<Item = NodeId> + '_ {
        let copies = self.copies.iter();
        let fit = copies.filter(|(copy, obstacle)| *copy != self.leader && obstacle.is_none());
        fit.map(|(copy, _)| *copy)
    }

    fn obstacle(&self, broker: NodeId) -> Option<Obstacle> {
        let mut copies = self.copies.iter();
        copies.find(|(copy, _)| *copy == broker)?.1
    }
}

/// The leaders of a deployment as they are, and as they are to be.
#[derive(Debug)]
pub(crate) struct Leaders {
    seats: Vec<Seat>,
    /// Partitions of which no broker says that it leads them, each with the
    /// leader that others name.
    unknown: Vec<(String, Option<NodeId>)>,
    /// How many partitions each broker is to lead.
    led: BTreeMap<NodeId, usize>,
}

impl Leaders {
    pub(crate) fn new(cluster: &Cluster) -> Self {
        let brokers = cluster.brokers().iter();
        let mut leaders = Self {
            seats: Vec::new(),
            unknown: Vec::new(),
            led: brokers.map(|(_, id)| (*id, 0)).collect(),
        };
        for row in cluster.partitions() {
            let leader = match seat(cluster, &row) {
                Ok(seat) => {
                    let leader = seat.leader;
                    leaders.seats.push(seat);
                    Some(leader)
                }
                Err(named) => {
                    leaders.unknown.push((row.label(), named));
                    named
                }
            };
            if let Some(leader) = leader {
                *leaders.led.entry(leader).or_default() += 1;
            }
        }
        leaders
    }

    /// Partitions that `broker` may lead, or any broker, though none says so:
    /// an election runs, or a shard does not answer.
    pub(crate) fn unknown(&self, broker: Option<NodeId>) -> Vec<String> {
        let may = |named: Option<NodeId>| broker.is_none() || named.is_none() || named == broker;
        let unknown = self.unknown.iter().filter(|(_, named)| may(*named));
        unknown.map(|(partition, _)| partition.clone()).collect()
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
            match seat.others().min_by_key(|other| self.leads(*other)) {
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

    /// Which broker leads too few, also after [`Self::balance`], and what keeps
    /// it from more. `None` if they are spread evenly.
    pub(crate) fn uneven(&self, cluster: &Cluster) -> Option<(String, String)> {
        let (few, least) = self.led.iter().min_by_key(|(_, led)| **led)?;
        let (many, most) = self.led.iter().max_by_key(|(_, led)| **led)?;
        if most - least < 2 {
            return None;
        }
        let mut obstacles = BTreeMap::<Obstacle, Vec<String>>::new();
        for seat in self.seats.iter().filter(|seat| seat.leader == *many) {
            if let Some(obstacle) = seat.obstacle(*few) {
                let partitions = obstacles.entry(obstacle).or_default();
                partitions.push(seat.partition.clone());
            }
        }
        let why = obstacles
            .iter()
            .map(|(why, partitions)| why.says(partitions));
        let mut why: Vec<_> = why.collect();
        let unknown = self.unknown(Some(*many));
        if !unknown.is_empty() {
            why.push(format!("nobody says who leads {}", format::some(&unknown)));
        }
        let name = |id| cluster.broker_name(id).unwrap_or("a broker");
        let (few, many) = (name(*few), name(*many));
        let least = format::plural(*least, "partition");
        Some((
            format!("{few} leads {least} and {many} {most}"),
            why.join("; "),
        ))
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

/// The partition in `row`, if its leader says that it leads. Otherwise the
/// leader that others name, if any.
fn seat(cluster: &Cluster, row: &PartitionRow<'_>) -> Result<Seat, Option<NodeId>> {
    let best = row.best().filter(|_| !row.leaderless()).ok_or(None)?;
    let leader = best.status.leader.ok_or(None)?;
    let led = |member: &Member| member.link == Link::Up && member.id() == Some(leader);
    let from = cluster.members.iter().position(led);
    if from.is_some() && !best.leads() {
        return Err(Some(leader));
    }
    let links = from.and_then(|from| cluster.members[from].facts.connections.as_ref());
    let linked = |id: NodeId| {
        let mut links = links.iter().flat_map(|links| &links.brokers);
        links.all(|(broker, up)| *broker != id || *up)
    };
    let obstacle = |id: NodeId| match Cluster::behind(row, id) {
        Behind::Leader => None,
        _ if from.is_none() => Some(Obstacle::Leader),
        _ if !linked(id) => Some(Obstacle::Cut),
        Behind::Ops(behind) if behind < BEHIND => None,
        Behind::Ops(_) => Some(Obstacle::Late),
        Behind::Unknown => Some(Obstacle::Unknown),
    };
    let brokers = cluster.brokers().iter();
    Ok(Seat {
        partition: row.label(),
        group: row.group,
        from,
        leader,
        copies: brokers.map(|(_, id)| (*id, obstacle(*id))).collect(),
    })
}
