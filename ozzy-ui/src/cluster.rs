//! The brokers a console watches, and what their replies say together.

use crate::{
    facts::Facts,
    history::History,
    model::{Behind, ClientLinks, CursorRow, GroupRow, PartitionRow, Replica},
};
use ozzy_proto::{
    ConsumerGroupId, GroupId, NodeId,
    admin::{PartitionState, Reply, TopicRow, Topics},
};
use std::collections::{BTreeMap, BTreeSet};

/// A broker's admin link as the frontend last saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Link {
    /// The broker has not finished a handshake yet.
    Connecting,
    /// The broker finished its handshake, and answers.
    Up,
    /// The broker is connected, but left the last request unanswered. Its
    /// host may be dead, or it hangs.
    Silent,
    /// The broker went away; screens show its last replies.
    Lost,
}

/// One watched broker.
#[derive(Debug)]
pub(crate) struct Member {
    /// What the deployment calls it, or its endpoint until it says so.
    name: String,
    pub(crate) endpoint: String,
    pub(crate) link: Link,
    pub(crate) facts: Facts,
    pub(crate) history: History,
    /// Its latest failure, and the replies until it counts as over.
    error: Option<(String, u8)>,
}

/// Replies without a failure that end one: more than a refresh gets, so a
/// request that fails each time does not flicker.
pub(crate) const RECOVERED: u8 = 10;

impl Member {
    fn new(name: String, endpoint: String) -> Self {
        Self {
            name,
            endpoint,
            link: Link::Connecting,
            facts: Facts::new(),
            history: History::default(),
            error: None,
        }
    }

    pub(crate) fn name(&self) -> &str {
        match &self.facts.broker {
            Some(broker) => &broker.name,
            None => &self.name,
        }
    }

    /// Whether the broker has finished its handshake.
    pub(crate) fn connected(&mut self, up: bool) {
        self.link = match (up, self.link) {
            // Only an answer tells that it is back.
            (true, Link::Silent) => Link::Silent,
            (true, _) => Link::Up,
            (false, Link::Connecting) => Link::Connecting,
            (false, _) => {
                self.facts.outdate();
                Link::Lost
            }
        };
    }

    /// Its latest failure, unless it has recovered.
    pub(crate) fn error(&self) -> Option<&str> {
        self.error.as_ref().map(|(error, _)| error.as_str())
    }

    /// It answers that it refuses a request.
    pub(crate) fn refused(&mut self, reason: String) {
        self.link = Link::Up;
        self.error = Some((reason, RECOVERED));
    }

    /// It left a request unanswered, for `reason`.
    pub(crate) fn unanswered(&mut self, reason: String) {
        if self.link == Link::Up {
            self.link = Link::Silent;
        }
        self.error = Some((reason, RECOVERED));
    }

    pub(crate) fn id(&self) -> Option<NodeId> {
        self.facts.broker.as_ref().map(|broker| broker.id)
    }

    /// Keep an observation. Returns the reply if it answers a command.
    pub(crate) fn take(&mut self, reply: Reply) -> Option<Reply> {
        self.link = Link::Up;
        self.error = match self.error.take() {
            Some((error, left @ 2..)) => Some((error, left - 1)),
            _ => None,
        };
        let facts = &mut self.facts;
        match reply {
            Reply::Broker(broker) => facts.take_broker(broker),
            Reply::Counters(counters) => {
                facts.take_counters(counters);
                let rate = |event| facts.counter(event).and_then(|(_, rate)| rate);
                let (written, read) = (rate("io_write_bytes"), rate("io_read_bytes"));
                self.history.written.push(written.unwrap_or(0.0));
                self.history.read.push(read.unwrap_or(0.0));
            }
            Reply::Partitions(partitions) => {
                facts.take_partitions(partitions);
                let replicas = facts.statuses().map(|status| Replica { facts, status });
                let led = replicas.filter(Replica::leads);
                let records = led.filter_map(|led| facts.records(led.status.group));
                // The sum of nothing is -0.0.
                self.history.records.push(records.sum::<f64>() + 0.0);
            }
            Reply::Topics(topics) => facts.take_topics(topics),
            Reply::Connections(connections) => facts.connections = Some(connections),
            Reply::Devices(devices) => facts.devices = devices,
            Reply::Clients(clients) => facts.clients = clients,
            Reply::Logs(logs) => facts.logs = logs,
            command => return Some(command),
        }
        None
    }
}

/// The watched brokers of one deployment.
#[derive(Debug)]
pub(crate) struct Cluster {
    pub(crate) members: Vec<Member>,
    /// The broker whose counters and facts show, and which gets commands.
    selected: usize,
}

impl Cluster {
    /// Watch the brokers with these names and endpoints.
    pub(crate) fn new(brokers: impl IntoIterator<Item = (String, String)>) -> Self {
        let brokers = brokers.into_iter();
        Self {
            members: (brokers.map(|(name, endpoint)| Member::new(name, endpoint))).collect(),
            selected: 0,
        }
    }

    pub(crate) fn selected(&self) -> usize {
        self.selected
    }

    /// Turn to broker `index`, if there is one.
    pub(crate) fn select(&mut self, index: usize) {
        if index < self.members.len() {
            self.selected = index;
        }
    }

    pub(crate) fn current(&self) -> Option<&Member> {
        self.members.get(self.selected)
    }

    /// The broker that takes a command: the selected one while it is
    /// connected, or any that is.
    pub(crate) fn commanded(&self) -> usize {
        let up = |index: &usize| self.members[*index].link == Link::Up;
        let all = 0..self.members.len();
        let others = all.filter(|index| *index != self.selected);
        let mut order = std::iter::once(self.selected).chain(others);
        order.find(up).unwrap_or(self.selected)
    }

    /// Whether the deployment has one broker, which replicates nothing.
    pub(crate) fn single(&self) -> bool {
        self.members.iter().any(|member| member.facts.single())
    }

    /// The ID of `member`, also if it never said so itself: others name the
    /// deployment's brokers.
    fn id_of(&self, member: &Member) -> Option<NodeId> {
        member.id().or_else(|| {
            let mut brokers = self.brokers().iter();
            Some(brokers.find(|(name, _)| *name == member.name)?.1)
        })
    }

    /// How many watched brokers do not answer and are linked to none that
    /// does. A linked one runs; only this console does not reach it.
    fn gone(&self) -> usize {
        let up = |member: &&Member| member.link == Link::Up;
        let links = self.members.iter().filter(up);
        let links = links.filter_map(|member| member.facts.connections.as_ref());
        let links = links.flat_map(|links| &links.brokers);
        let linked = links.filter(|(_, up)| *up).map(|(id, _)| *id);
        let mut linked: BTreeSet<_> = linked.collect();
        let (mut gone, mut unknown) = (0, 0_usize);
        for member in &self.members {
            let id = self.id_of(member);
            let linked = id.is_some_and(|id| linked.remove(&id));
            match member.link {
                Link::Up => {}
                _ if id.is_none() => unknown += 1,
                _ => gone += usize::from(!linked),
            }
        }
        // An endpoint without a name may be any of the linked brokers left.
        gone + unknown.saturating_sub(linked.len())
    }

    /// How many brokers are gone, and how many there are, if those left are
    /// no majority. A broker that is not watched may run.
    pub(crate) fn outvoted(&self) -> Option<(usize, usize)> {
        let gone = self.gone();
        let all = match self.brokers().len() {
            0 if gone == self.members.len() => gone,
            // Nobody has said yet how many there are.
            0 => return None,
            all => all,
        };
        let left = all.saturating_sub(gone);
        (all > 1 && left <= all / 2).then_some((gone, all))
    }

    /// Whether clients are served on the partition in `row`. A broker without
    /// a majority names a leader as before, but nothing is confirmed.
    pub(crate) fn serves(&self, row: &PartitionRow<'_>) -> bool {
        let reached = self.members.iter().any(|one| one.link == Link::Up);
        reached && self.outvoted().is_none() && row.serves() && !row.leaderless()
    }

    /// Whether the deployment has no keys, and so no principals.
    pub(crate) fn keyless(&self) -> bool {
        let mut brokers = self
            .members
            .iter()
            .filter_map(|one| one.facts.broker.as_ref());
        brokers.any(|broker| !broker.keys)
    }

    /// Every configured broker, whether this console watches it or not.
    pub(crate) fn brokers(&self) -> &[(String, NodeId)] {
        let facts = self.members.iter();
        let mut facts = facts.filter_map(|member| member.facts.broker.as_ref());
        facts.next().map_or(&[], |broker| &broker.brokers)
    }

    pub(crate) fn broker_name(&self, id: NodeId) -> Option<&str> {
        let mut brokers = self.brokers().iter();
        let found = brokers.find(|(_, broker)| *broker == id);
        found.map(|(name, _)| name.as_str())
    }

    /// The watched broker with this ID.
    pub(crate) fn member(&self, id: NodeId) -> Option<&Member> {
        let mut members = self.members.iter();
        members.find(|member| self.id_of(member) == Some(id))
    }

    /// The topics as the first connected broker lists them.
    pub(crate) fn topics(&self) -> Option<&Topics> {
        let listed = |member: &&Member| member.facts.topics.is_some();
        let up = |member: &&Member| listed(member) && member.link == Link::Up;
        let mut members = self.members.iter();
        let found = members.clone().find(up).or_else(|| members.find(listed));
        found?.facts.topics.as_ref()
    }

    pub(crate) fn topic(&self, name: &str) -> Option<&TopicRow> {
        let mut rows = self.topics()?.rows.iter();
        rows.find(|row| row.name == name)
    }

    /// Every partition any watched broker names or reports, by topic and
    /// number, with the replicas that connected brokers report.
    pub(crate) fn partitions(&self) -> Vec<PartitionRow<'_>> {
        let mut rows = BTreeMap::<GroupId, PartitionRow<'_>>::new();
        // What a broker said before it went away would hide that others
        // elect a new leader. Without any broker, it is all there is.
        let any = self.members.iter().any(|member| member.link == Link::Up);
        let heard = |member: &&Member| !any || member.link == Link::Up;
        for member in self.members.iter().filter(heard) {
            let names = member.facts.broker.iter();
            for name in names.flat_map(|broker| &broker.partitions) {
                rows.entry(name.group)
                    .or_insert_with(|| PartitionRow::new(name.group))
                    .name = Some(name);
            }
            let facts = &member.facts;
            for status in facts.statuses() {
                rows.entry(status.group)
                    .or_insert_with(|| PartitionRow::new(status.group))
                    .replicas
                    .push(Replica { facts, status });
            }
        }
        let mut rows: Vec<_> = rows.into_values().collect();
        rows.sort_by(|a, b| a.order().cmp(&b.order()));
        rows
    }

    /// Every client of a connected broker, by its ID.
    pub(crate) fn clients(&self) -> Vec<ClientLinks<'_>> {
        let mut clients = BTreeMap::<NodeId, ClientLinks<'_>>::new();
        for member in self.members.iter().filter(|one| one.link == Link::Up) {
            for row in &member.facts.clients {
                let client = clients.entry(row.node);
                let client = client.or_insert_with(|| ClientLinks::new(row));
                client.add(member.name(), row);
            }
        }
        clients.into_values().collect()
    }

    /// How far `broker` is behind on the partition in `row`, from what the
    /// replicas say.
    pub(crate) fn behind(row: &PartitionRow<'_>, broker: NodeId) -> Behind {
        let Some(best) = row.best() else {
            return Behind::Unknown;
        };
        let status = best.status;
        if status.state == PartitionState::Electing {
            return Behind::Unknown;
        }
        if status.leader == Some(broker) {
            return Behind::Leader;
        }
        let leads = best.leads();
        let mut followers = status.followers.iter();
        if let Some((_, acknowledged)) = followers.find(|(id, _)| leads && *id == broker) {
            return Behind::Ops(status.accepted.saturating_sub(*acknowledged));
        }
        // Without the leader, a replica knows only its own distance to the
        // commit the leader announced.
        let mut replicas = row.replicas.iter();
        let own = replicas.find(|replica| replica.broker() == Some(broker));
        // A copy that catches up may not know even that.
        let known = own.map(|own| own.status);
        let known = known.filter(|own| !matches!(own.state, PartitionState::CatchingUp(_)));
        known.map_or(Behind::Unknown, |own| {
            Behind::Ops(own.leader_commit.saturating_sub(own.accepted))
        })
    }

    /// How many partitions `broker` leads.
    pub(crate) fn leads(rows: &[PartitionRow<'_>], broker: NodeId) -> usize {
        let led = |row: &&PartitionRow<'_>| row.leader() == Some(broker);
        rows.iter().filter(led).count()
    }

    /// Consumer groups by label, from every partition's committed state.
    pub(crate) fn groups<'a>(rows: &[PartitionRow<'a>]) -> Vec<GroupRow<'a>> {
        let mut groups = BTreeMap::<ConsumerGroupId, GroupRow<'a>>::new();
        for row in rows {
            let Some((log, replica)) = row.log() else {
                continue;
            };
            for status in &log.groups {
                let topic = row.name.map(|name| name.topic.as_str());
                let group = groups.entry(status.id);
                let group = group.or_insert_with(|| GroupRow::new(status.id));
                group.label = format!("{}/{}", topic.unwrap_or("?"), status.name);
                group.topic = topic;
                group.status = Some(status);
            }
            for cursor in &log.cursors {
                let group = groups.entry(cursor.group);
                let group = group.or_insert_with(|| GroupRow::new(cursor.group));
                group.cursors.push(CursorRow {
                    partition: row.label(),
                    cursor,
                    first_offset: log.first_offset,
                    next_offset: log.next_offset,
                    records: replica.facts.records(row.group),
                    progress: replica.facts.progress(row.group, cursor.group),
                });
            }
        }
        let mut groups: Vec<_> = groups.into_values().collect();
        groups.sort_by(|a, b| a.label.cmp(&b.label));
        groups
    }
}
