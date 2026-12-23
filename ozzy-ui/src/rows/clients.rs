//! Every connected client: whose it is, where it is, and what it does.

use crate::{
    cluster::Cluster,
    format,
    model::ClientLinks,
    table::{Column, Line, Value, column},
};

pub(super) const COLUMNS: [Column; 7] = [
    column("Client", 36, true),
    column("Holder", 20, true),
    column("Address", 15, true),
    column("Does", 13, false),
    column("Connected", 11, true),
    column("Brokers", 18, false),
    column("Groups", 0, false),
];

pub(super) fn lines(cluster: &Cluster) -> Vec<Line> {
    let rows = cluster.partitions();
    let groups = Cluster::groups(&rows);
    let line = |client: &ClientLinks<'_>| {
        let row = client.row;
        let node = row.node.to_string();
        let groups = groups.iter().filter(|group| group.has(row.node));
        let groups: Vec<_> = groups.map(|group| group.label.as_str()).collect();
        let connected = row.connected_ms;
        let values = vec![
            Value::text(node.clone()),
            Value::text(row.holder.clone().unwrap_or_default()),
            Value::text(client.address()),
            Value::text(client.does()),
            Value::number(connected as f64, format::uptime(connected)),
            Value::text(client.brokers.join(" ")),
            Value::text(groups.join(" ")),
        ];
        Line::new(node, values)
    };
    cluster.clients().iter().map(line).collect()
}
