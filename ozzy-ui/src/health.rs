//! What is wrong with a deployment, as far as its brokers' replies say.

use crate::{
    Screen,
    cluster::{Cluster, Link, Member},
    devices::Device,
    format,
    model::{Behind, CursorRow, GroupRow, PartitionRow},
};
use ozzy_proto::{
    NodeId,
    admin::{CheckpointWait, LogLevel, TopicState},
};

/// How bad a [`Problem`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    /// Clients are cut off from something, or records are at risk.
    Critical,
    /// It works, with less headroom or fewer copies than it should have.
    Warning,
}

/// One thing an operator should look at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Problem {
    /// How bad it is.
    pub severity: Severity,
    /// What it is about: a broker, partitions, a group, or a topic.
    pub subject: String,
    /// What is wrong with it.
    pub what: String,
    /// What it means or what to do.
    pub hint: &'static str,
    /// The screen that shows more.
    pub screen: Screen,
    /// How many before it have the same subject and hint.
    place: usize,
}

impl Problem {
    /// Names the problem while its numbers change.
    pub(crate) fn key(&self) -> String {
        format!("{} {} {}", self.subject, self.hint, self.place)
    }
}

/// A replica this many operations behind lags, if they are also more than
/// [`BEHIND_SECONDS`] of the partition's traffic.
pub(crate) const BEHIND: u64 = 1000;
const BEHIND_SECONDS: f64 = 5.0;
/// A growing lag of this many seconds of records is a problem.
const LAG_SECONDS: f64 = 60.0;
/// Share of a limit from which it is nearly reached.
const NEARLY: f64 = 0.9;
/// How long an error in a broker's log counts.
const RECENT_MS: u64 = 10 * 60 * 1000;

/// The problems of `cluster`, the worst first.
pub(crate) fn problems(cluster: &Cluster) -> Vec<Problem> {
    let mut found = Findings::default();
    found.majority(cluster);
    for member in &cluster.members {
        found.broker(cluster, member);
    }
    let rows = cluster.partitions();
    found.partitions(cluster, &rows);
    found.topics(cluster);
    for group in Cluster::groups(&rows) {
        found.group(&group);
    }
    found.0.sort_by_key(|problem| problem.severity);
    found.0
}

#[derive(Debug, Default)]
struct Findings(Vec<Problem>);

impl Findings {
    fn add(
        &mut self,
        (severity, screen): (Severity, Screen),
        subject: impl Into<String>,
        what: impl Into<String>,
        hint: &'static str,
    ) {
        let subject = subject.into();
        let same = |found: &&Problem| found.subject == subject && found.hint == hint;
        self.0.push(Problem {
            severity,
            place: self.0.iter().filter(same).count(),
            subject,
            what: what.into(),
            hint,
            screen,
        });
    }

    /// Too few brokers for a majority. Those that are left do not say so:
    /// each waits for another one.
    fn majority(&mut self, cluster: &Cluster) {
        if let Some((gone, all)) = cluster.outvoted() {
            let what = format!("{gone} of {all} brokers do not answer, so no write is confirmed");
            let hint = "writes wait until a majority of the brokers run and reach each other";
            let place = (Severity::Critical, Screen::Overview);
            self.add(place, "deployment", what, hint);
        }
    }

    /// A broker that does not answer has that problem alone: whatever else it
    /// said is old.
    fn broker(&mut self, cluster: &Cluster, member: &Member) {
        let name = member.name();
        let severity = if cluster.members.len() == 1 || cluster.single() {
            Severity::Critical
        } else {
            Severity::Warning
        };
        match member.link {
            Link::Connecting => {
                let what = format!("not reached yet at {}", member.endpoint);
                let hint = "check that it runs, and the endpoint and keys";
                return self.add((severity, Screen::Overview), name, what, hint);
            }
            Link::Lost => {
                let what = format!("gone from {}", member.endpoint);
                let hint = "its partitions have one copy less until it is back";
                return self.add((severity, Screen::Overview), name, what, hint);
            }
            Link::Silent => {
                let what = member.error().unwrap_or("no reply");
                let hint = "it is connected; it hangs, or its host is gone without a word";
                return self.add((severity, Screen::Overview), name, what, hint);
            }
            Link::Up => {}
        }
        if let Some(error) = member.error() {
            let hint = "this broker's part of the screens is old or missing";
            self.add(WARN_OVERVIEW, name, error, hint);
        }
        match member.facts.missing_shards() {
            0 => {}
            silent => {
                let what = format!("{silent} shards did not answer within a second");
                let hint = "they are overloaded or stuck; see Counters and Logs";
                self.add(WARN_OVERVIEW, name, what, hint);
            }
        }
        if let Some((left, all)) = member.facts.replacing() {
            let what = format!("lost stores; {left} of {all} partitions do not vote yet");
            let hint = "it takes their records from both others; keep those running";
            let place = (Severity::Warning, Screen::Replication);
            self.add(place, name, what, hint);
        }
        self.links(cluster, member);
        self.devices(member);
        self.counters(member);
        self.errors(member);
    }

    /// Its links to the other brokers, its clocks, and its clients.
    fn links(&mut self, cluster: &Cluster, member: &Member) {
        let Some(links) = &member.facts.connections else {
            return;
        };
        for (id, up) in &links.brokers {
            // A broker that is gone is its own problem.
            let gone = (cluster.member(*id)).is_some_and(|other| other.link != Link::Up);
            if !up && !gone {
                let peer = cluster.broker_name(*id).unwrap_or("a broker");
                let what = format!("no link to {peer}");
                let hint = "both run; check the network between them, and their logs";
                self.add(WARN_OVERVIEW, member.name(), what, hint);
            }
        }
        // Without samples there is nothing to compare its clock with.
        if links.clock_paused && !links.clock_offsets.is_empty() {
            let offsets = links.clock_offsets.iter();
            let offsets: Vec<_> = offsets.map(|(_, ms)| format!("{ms} ms")).collect();
            let what = format!("its clock and the others' disagree {}", offsets.join(", "));
            let hint = "delayed release, age retention, and idle expiry wait; check NTP";
            self.add(WARN_OVERVIEW, member.name(), what.trim_end(), hint);
        }
        let limit = member
            .facts
            .broker
            .as_ref()
            .map(|broker| broker.max_clients);
        if let Some(limit) = limit
            && f64::from(links.clients) >= f64::from(limit) * NEARLY
        {
            let what = format!("{} of {limit} clients", links.clients);
            let hint = "raise limits.max_clients before new ones are refused";
            self.add(WARN_OVERVIEW, member.name(), what, hint);
        }
    }

    /// Devices that are full, or will be.
    fn devices(&mut self, member: &Member) {
        for device in Device::all(&member.facts) {
            let Some(space) = device.row.space else {
                continue;
            };
            let (name, free) = (&device.row.name, format::bytes(space.available as f64));
            if let Some(severity) = device.severity() {
                let what = format!("device {name} has {free} left");
                let hint = "without room its partitions stop; add space or shorten retention";
                self.add((severity, Screen::Overview), member.name(), what, hint);
            } else if device.growth > space.available {
                let growth = format::bytes(device.growth as f64);
                let what = format!("device {name} has {free} left, and topics may take {growth}");
                let hint = "their retention keeps more than fits; shorten it or add space";
                self.add(WARN_OVERVIEW, member.name(), what, hint);
            }
        }
    }

    /// What its counters say. A failed I/O operation stays a problem until the
    /// broker restarts, and anything else lasts as long as it goes on.
    fn counters(&mut self, member: &Member) {
        let name = member.name();
        let counter = |event| member.facts.counter(event);
        let rate = |event| {
            let rate = counter(event).and_then(|(_, rate)| rate);
            rate.filter(|rate| *rate > 0.0)
        };
        if let Some((failed @ 1.., failing)) = counter("io_failed") {
            let severity = match failing {
                Some(rate) if rate > 0.0 => Severity::Critical,
                _ => Severity::Warning,
            };
            let what = format!("{} failed I/O operations", format::count(failed));
            let hint = "check the device and its free space";
            self.add((severity, Screen::Logs), name, what, hint);
        }
        if let Some(rate) = rate("io_slow") {
            let what = format!(
                "{} disk operations a second take over 100 ms",
                format::rate(rate)
            );
            let hint = "records are confirmed only once they are on disk; find what slows it";
            self.add((Severity::Warning, Screen::Counters), name, what, hint);
        }
        if let Some(rate) = rate("client_limit_refusal") {
            let what = format!("refuses {} clients a second", format::rate(rate));
            let hint = "it has limits.max_clients already";
            let place = (Severity::Critical, Screen::Overview);
            self.add(place, name, what, hint);
        }
        if let Some(rate) = rate("client_key_refusal") {
            let what = format!("refuses {} connections a second", format::rate(rate));
            let hint = "their key is unknown or another's; the log names it and says why";
            self.add((Severity::Warning, Screen::Logs), name, what, hint);
        }
        if rate("version_refusal").is_some() {
            let what = "refuses programs of another protocol version".to_owned();
            let hint = "the log says which; run releases of one protocol version";
            self.add((Severity::Critical, Screen::Logs), name, what, hint);
        }
        if let Some(rate) = rate("native_admission_refusal") {
            let what = format!("refuses {} appends a second", format::rate(rate));
            let hint = "it is at a limit, or a partition is moving; producers retry";
            self.add((Severity::Warning, Screen::Counters), name, what, hint);
        }
    }

    /// Recent errors in its log.
    fn errors(&mut self, member: &Member) {
        let now = member.facts.uptime_ms();
        let logs = member.facts.logs.iter();
        let recent = logs.filter(|entry| {
            entry.level == LogLevel::Error && now.saturating_sub(entry.uptime_ms) < RECENT_MS
        });
        let recent: Vec<_> = recent.collect();
        if let Some(last) = recent.last() {
            let what = match recent.len() {
                1 => format!("logged an error: {}", last.message),
                count => format!("logged {count} errors, the last: {}", last.message),
            };
            let hint = "in the last 10 minutes";
            self.add((Severity::Warning, Screen::Logs), member.name(), what, hint);
        }
    }

    fn partitions(&mut self, cluster: &Cluster, rows: &[PartitionRow<'_>]) {
        let electing: Vec<_> = rows.iter().filter(|row| row.leaderless()).collect();
        if !electing.is_empty() {
            let hint = "clients wait; two of its three brokers must run and reach each other";
            let place = (Severity::Critical, Screen::Replication);
            self.add(place, named(&electing), "no leader", hint);
        }
        let idle = |row: &&PartitionRow<'_>| {
            let reported = !row.replicas.is_empty();
            reported && !row.leaderless() && !row.serves() && !row.hearsay()
        };
        let waiting: Vec<_> = rows.iter().filter(idle).collect();
        if !waiting.is_empty() {
            let hint = "it recovers its journal, or waits for its first commit";
            let place = (Severity::Critical, Screen::Partitions);
            self.add(place, named(&waiting), "not serving yet", hint);
        }
        for (name, id) in cluster.brokers() {
            // A broker that is gone is its own problem.
            if (cluster.member(*id)).is_some_and(|member| member.link != Link::Up) {
                continue;
            }
            self.damaged(name, *id, cluster.single(), rows);
            self.waiting(name, *id, rows);
            let late = |row: &&PartitionRow<'_>| lags(row, *id) && waits(row, *id).is_none();
            let late: Vec<_> = rows.iter().filter(late).collect();
            if !late.is_empty() {
                let what = format!("{name} is far behind");
                let hint = "until it catches up, one more failure stops them";
                let place = (Severity::Warning, Screen::Replication);
                self.add(place, named(&late), what, hint);
            }
        }
        let full: Vec<_> = rows.iter().filter(|row| nearly_full(row)).collect();
        if !full.is_empty() {
            let what = "nearly every deduplication identity is taken";
            let hint = "producers wait while none is free; raise the limit or shorten the window";
            let place = (Severity::Warning, Screen::Partitions);
            self.add(place, named(&full), what, hint);
        }
    }

    /// Copies of the broker `name` that are not what was written.
    fn damaged(&mut self, name: &str, id: NodeId, single: bool, rows: &[PartitionRow<'_>]) {
        let damaged = |row: &&PartitionRow<'_>| {
            let mut replicas = row.replicas.iter();
            replicas.any(|it| it.broker() == Some(id) && it.damaged_segments() > 0)
        };
        let damaged: Vec<_> = rows.iter().filter(damaged).collect();
        if damaged.is_empty() {
            return;
        }
        let (severity, hint) = if single {
            let hint = "read their records out before this broker stops: it will not start again";
            (Severity::Critical, hint)
        } else {
            let hint = "restart that broker with recover --quarantine; GETTING_STARTED.md says how";
            (Severity::Warning, hint)
        };
        let what = format!("{name} has damaged segments");
        self.add((severity, Screen::Logs), named(&damaged), what, hint);
    }

    /// Copies of the broker `name` that cannot catch up by themselves.
    fn waiting(&mut self, name: &str, id: NodeId, rows: &[PartitionRow<'_>]) {
        for (wait, what, hint) in [
            (
                CheckpointWait::Room,
                "has no room to catch up",
                "add space on that broker; GETTING_STARTED.md says how much, and what else helps",
            ),
            (
                CheckpointWait::Memory,
                "has no memory to catch up",
                "it goes on once there is some; if it stays so, restart that broker",
            ),
            (
                CheckpointWait::Unfit,
                "cannot take the checkpoint it needs",
                "it exceeds that broker's limits; run one version and configuration on all",
            ),
        ] {
            let stuck = |row: &&PartitionRow<'_>| waits(row, id) == Some(wait);
            let stuck: Vec<_> = rows.iter().filter(stuck).collect();
            if !stuck.is_empty() {
                let place = (Severity::Warning, Screen::Replication);
                self.add(place, named(&stuck), format!("{name} {what}"), hint);
            }
        }
    }

    /// Topics that one broker serves and another does not.
    fn topics(&mut self, cluster: &Cluster) {
        let ready = |member: &Member, name: &str| {
            let topics = member.facts.topics.as_ref()?;
            let mut rows = topics.rows.iter();
            let row = rows.find(|row| row.name == name);
            Some(row.is_some_and(|row| row.state == TopicState::Ready))
        };
        let up = |member: &&Member| member.link == Link::Up;
        for topic in cluster.topics().iter().flat_map(|topics| &topics.rows) {
            let brokers: Vec<_> = (cluster.members.iter().filter(up))
                .filter_map(|member| Some((member.name(), ready(member, &topic.name)?)))
                .collect();
            let missing = brokers.iter().filter(|(_, ready)| !ready);
            let missing: Vec<_> = missing.map(|(name, _)| *name).collect();
            if !missing.is_empty() && missing.len() < brokers.len() {
                let what = format!("not ready on {}", missing.join(" and "));
                let hint = "if it stays so, see that broker's log";
                let place = (Severity::Warning, Screen::Topics);
                self.add(place, format!("topic {}", topic.name), what, hint);
            }
        }
    }

    fn group(&mut self, group: &GroupRow<'_>) {
        let place = (Severity::Warning, Screen::Groups);
        let subject = || format!("group {}", group.label);
        let lag = group.lag();
        let missed: u64 = group.cursors.iter().map(CursorRow::missed).sum();
        if missed > 0 {
            let what = format!("missed {} records", format::count(missed));
            let hint = "retention deleted them before the group read them";
            self.add(place, subject(), what, hint);
        }
        if group.status.is_some() && group.members() == 0 && lag > 0 {
            let what = format!("no members, and {} records to read", format::count(lag));
            let hint = "start a consumer, or delete the group if nobody needs it";
            return self.add(place, subject(), what, hint);
        }
        let records: f64 = group.cursors.iter().filter_map(|row| row.records).sum();
        if let Some(trend) = group.trend()
            && trend > 0.0
            && lag as f64 > records * LAG_SECONDS
        {
            let what = format!(
                "{} records behind, {} more each second",
                format::count(lag),
                format::rate(trend)
            );
            let hint = "its members are slower than the producers; add members";
            self.add(place, subject(), what, hint);
        }
    }
}

const WARN_OVERVIEW: (Severity, Screen) = (Severity::Warning, Screen::Overview);

/// What keeps the copy of `broker` from catching up on the partition in `row`.
fn waits(row: &PartitionRow<'_>, broker: NodeId) -> Option<CheckpointWait> {
    let mut replicas = row.replicas.iter();
    let own = replicas.find(|replica| replica.broker() == Some(broker))?;
    own.waits()
}

/// Whether `broker` is far behind on the partition in `row`.
fn lags(row: &PartitionRow<'_>, broker: NodeId) -> bool {
    let Behind::Ops(behind) = Cluster::behind(row, broker) else {
        return false;
    };
    let traffic = row.operations().unwrap_or(0.0);
    behind >= BEHIND && behind as f64 > traffic * BEHIND_SECONDS
}

/// Whether the partition in `row` has few deduplication identities left.
fn nearly_full(row: &PartitionRow<'_>) -> bool {
    let limits = row.log().and_then(|(log, _)| {
        let limit = log.dedup_limit?.get();
        Some((log.dedup_entries, limit))
    });
    limits.is_some_and(|(entries, limit)| entries as f64 >= limit as f64 * NEARLY)
}

/// The first few of `rows` by name, and how many more there are.
fn named(rows: &[&PartitionRow<'_>]) -> String {
    let names: Vec<_> = rows.iter().map(|row| row.label()).collect();
    format::some(&names)
}
