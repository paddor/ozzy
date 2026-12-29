//! What the brokers say, as a page that Prometheus reads.

use crate::{
    cluster::{Cluster, Link, Member},
    health::{Severity, problems},
    model::{Behind, CursorRow, GroupRow, PartitionRow},
};
use ozzy_proto::admin::EventKind;
use std::fmt::{Display, Write as _};

/// One metric with a sample for each combination of its labels.
struct Metric {
    text: String,
    name: &'static str,
    empty: bool,
}

impl Metric {
    fn new(name: &'static str, kind: &str, help: &str) -> Self {
        Self {
            text: format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"),
            name,
            empty: true,
        }
    }

    fn gauge(name: &'static str, help: &str) -> Self {
        Self::new(name, "gauge", help)
    }

    fn add(&mut self, labels: &[(&str, &str)], value: impl Display) {
        self.empty = false;
        self.text.push_str(self.name);
        for (index, (label, value)) in labels.iter().enumerate() {
            let before = if index == 0 { '{' } else { ',' };
            let _ = write!(self.text, "{before}{label}=\"{}\"", escaped(value));
        }
        let after = if labels.is_empty() { "" } else { "}" };
        let _ = writeln!(self.text, "{after} {value}");
    }
}

/// A label's value within its quotes.
fn escaped(value: &str) -> String {
    let value = value.replace('\\', "\\\\").replace('"', "\\\"");
    value.replace('\n', "\\n")
}

/// Every metric that has a sample.
#[derive(Default)]
struct Page(String);

impl Page {
    fn put<const N: usize>(&mut self, metrics: [Metric; N]) {
        for metric in metrics.into_iter().filter(|metric| !metric.empty) {
            self.0.push_str(&metric.text);
        }
    }

    /// Brokers, with their clients and links.
    fn brokers(&mut self, cluster: &Cluster) {
        let mut up = Metric::gauge("ozzy_up", "Whether the broker answers.");
        let mut uptime = Metric::gauge("ozzy_uptime_seconds", "Time since the broker started.");
        let mut clients = Metric::gauge("ozzy_clients", "Connected clients.");
        let mut limit = Metric::gauge("ozzy_clients_limit", "Clients the broker takes.");
        let mut links = Metric::gauge(
            "ozzy_link_up",
            "Whether the broker is connected to another one.",
        );
        for member in &cluster.members {
            let broker = ("broker", member.name());
            up.add(&[broker], u8::from(member.link == Link::Up));
        }
        for member in answering(cluster) {
            let broker = ("broker", member.name());
            let facts = &member.facts;
            uptime.add(&[broker], facts.uptime_ms() as f64 / 1000.0);
            if let Some(said) = &facts.broker {
                limit.add(&[broker], said.max_clients);
            }
            let Some(connections) = &facts.connections else {
                continue;
            };
            clients.add(&[broker], connections.clients);
            for (other, up) in &connections.brokers {
                let id = other.to_string();
                let to = cluster.broker_name(*other).unwrap_or(&id);
                links.add(&[broker, ("to", to)], u8::from(*up));
            }
        }
        self.put([up, uptime, clients, limit, links]);
    }

    fn devices(&mut self, cluster: &Cluster) {
        let mut size = Metric::gauge("ozzy_device_bytes", "Size of a storage device.");
        let mut free = Metric::gauge(
            "ozzy_device_free_bytes",
            "What is left for the broker on a storage device.",
        );
        for member in answering(cluster) {
            for device in &member.facts.devices {
                let labels = [("broker", member.name()), ("device", device.name.as_str())];
                if let Some(space) = device.space {
                    size.add(&labels, space.total);
                    free.add(&labels, space.available);
                }
            }
        }
        self.put([size, free]);
    }

    /// The event counters of the brokers, whatever they count.
    fn events(&mut self, cluster: &Cluster) {
        let help = "What the broker counted since it started, by event.";
        let mut counts = Metric::new("ozzy_events_total", "counter", help);
        let help = "Levels of the broker, and the highest ones since it started.";
        let mut levels = Metric::gauge("ozzy_level", help);
        for member in answering(cluster) {
            let Some(counters) = &member.facts.counters.current else {
                continue;
            };
            for ((event, kind), total) in counters.events.iter().zip(&counters.totals) {
                let labels = [("broker", member.name()), ("event", event.as_str())];
                match kind {
                    EventKind::Count => counts.add(&labels, total),
                    EventKind::Peak | EventKind::Gauge => levels.add(&labels, total),
                }
            }
        }
        self.put([counts, levels]);
    }

    /// What each broker has of the partitions.
    fn copies(&mut self, cluster: &Cluster, rows: &[PartitionRow<'_>]) {
        let mut leads = Metric::gauge(
            "ozzy_partition_leader",
            "Whether the broker leads the partition.",
        );
        let mut behind = Metric::gauge(
            "ozzy_partition_behind_operations",
            "How far the broker's copy is behind the leader's, if anyone knows.",
        );
        for (name, id) in cluster.brokers() {
            for row in rows {
                let Some(partition) = row.name else {
                    continue;
                };
                let number = partition.partition.to_string();
                let labels = [
                    ("broker", name.as_str()),
                    ("topic", partition.topic.as_str()),
                    ("partition", number.as_str()),
                ];
                leads.add(&labels, u8::from(row.leader() == Some(*id)));
                match Cluster::behind(row, *id) {
                    Behind::Leader => behind.add(&labels, 0),
                    Behind::Ops(operations) => behind.add(&labels, operations),
                    Behind::Unknown => {}
                }
            }
        }
        self.put([leads, behind]);
    }

    /// Which partitions clients can use. Also said when nobody can be asked.
    fn serves(&mut self, cluster: &Cluster, rows: &[PartitionRow<'_>]) {
        let mut serves = Metric::gauge("ozzy_partition_serves", "Whether a broker serves it.");
        for row in rows {
            if let Some(name) = row.name {
                let number = name.partition.to_string();
                let labels = [("topic", name.topic.as_str()), ("partition", &number)];
                serves.add(&labels, u8::from(cluster.serves(row)));
            }
        }
        self.put([serves]);
    }

    /// What there is of each partition once, whoever has it.
    fn partitions(&mut self, cluster: &Cluster, rows: &[PartitionRow<'_>]) {
        let mut first = Metric::gauge("ozzy_partition_first_offset", "The earliest record.");
        let mut next = Metric::gauge(
            "ozzy_partition_next_offset",
            "The offset the next record gets. Its rate is that of the records.",
        );
        let mut bytes = Metric::gauge("ozzy_partition_bytes", "What one copy takes.");
        let mut damaged = Metric::gauge(
            "ozzy_partition_damaged_segments",
            "Segments of a copy that a storage check found damaged.",
        );
        for row in rows {
            let Some(name) = row.name else {
                continue;
            };
            let number = name.partition.to_string();
            let labels = [("topic", name.topic.as_str()), ("partition", &number)];
            if let Some((log, _)) = row.log() {
                first.add(&labels, log.first_offset);
                next.add(&labels, log.next_offset);
                bytes.add(&labels, log.segment_bytes);
            }
            for copy in row.replicas.iter().filter(|copy| copy.status.log.is_some()) {
                let broker = copy.broker().and_then(|id| cluster.broker_name(id));
                let [topic, partition] = labels;
                let labels = [("broker", broker.unwrap_or("?")), topic, partition];
                damaged.add(&labels, copy.damaged_segments());
            }
        }
        self.put([first, next, bytes, damaged]);
    }

    fn groups(&mut self, groups: &[GroupRow<'_>]) {
        let mut members = Metric::gauge("ozzy_group_members", "Members of a consumer group.");
        let mut lag = Metric::gauge(
            "ozzy_group_lag_records",
            "Records a consumer group has not processed yet.",
        );
        let mut missed = Metric::gauge(
            "ozzy_group_missed_records",
            "Records that retention removed before the group processed them.",
        );
        for group in groups {
            let (Some(topic), Some(status)) = (group.topic, group.status) else {
                continue;
            };
            let labels = [("topic", topic), ("group", status.name.as_str())];
            members.add(&labels, group.members());
            for cursor in &group.cursors {
                let number = cursor.partition.rsplit_once('/').map_or("", |(_, one)| one);
                let labels = [labels[0], labels[1], ("partition", number)];
                if let Some(records) = CursorRow::lag(cursor) {
                    lag.add(&labels, records);
                }
                missed.add(&labels, cursor.missed());
            }
        }
        self.put([members, lag, missed]);
    }

    fn problems(&mut self, cluster: &Cluster) {
        let mut problems_now = Metric::gauge(
            "ozzy_problems",
            "What is wrong now, as the console and `ozzy-admin status` say.",
        );
        let found = problems(cluster);
        for (name, severity) in [
            ("critical", Severity::Critical),
            ("warning", Severity::Warning),
        ] {
            let of = found.iter().filter(|problem| problem.severity == severity);
            problems_now.add(&[("severity", name)], of.count());
        }
        self.put([problems_now]);
    }
}

/// The brokers that answered every request last.
fn answering(cluster: &Cluster) -> impl Iterator<Item = &Member> {
    let members = cluster.members.iter();
    members.filter(|member| member.link == Link::Up)
}

/// All that `cluster` said last. What a broker said before it went away does
/// not count, but for the names of the partitions that nobody serves now.
pub(crate) fn page(cluster: &Cluster) -> String {
    let mut page = Page::default();
    page.brokers(cluster);
    page.problems(cluster);
    page.devices(cluster);
    let rows = cluster.partitions();
    page.serves(cluster, &rows);
    if answering(cluster).next().is_some() {
        page.copies(cluster, &rows);
        page.partitions(cluster, &rows);
        page.groups(&Cluster::groups(&rows));
    }
    page.events(cluster);
    page.0
}
