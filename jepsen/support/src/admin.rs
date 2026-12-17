use crate::Result;
use ozzy::admin::{Admin, Reply, Request};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::Instant;

/// How long a snapshot waits for the broker and its replies, within the
/// probe's own bound.
const WAIT: Duration = Duration::from_secs(25);

pub async fn snapshot(endpoint: &str) -> Result<Value> {
    let admin = Admin::connect(&ozzy::Context::new(), endpoint).await?;
    let deadline = Instant::now() + WAIT;
    let mut replies = Vec::new();
    for request in [Request::Broker, Request::Partitions, Request::Connections] {
        replies.push(admin.ask(&request, deadline).await?);
    }
    admin.close().await;
    let [
        Reply::Broker(broker),
        Reply::Partitions(partitions),
        Reply::Connections(connections),
    ] = replies.as_slice()
    else {
        return Err("unexpected admin reply".into());
    };
    let rows: Vec<_> = partitions
        .rows
        .iter()
        .map(|row| {
            let name = broker.partitions.iter().find(|p| p.group == row.group);
            json!({"group": row.group.to_string(), "topic": name.map(|p| &p.topic),
                "partition": name.map(|p| p.partition), "ready": row.ready,
                "view": row.view, "leader": row.leader.map(|id| id.to_string()),
                "accepted": row.accepted, "committed": row.committed,
                "applied": row.applied, "durable": row.durable,
                "disk_pending": row.disk_pending, "state": format!("{:?}", row.state)})
        })
        .collect();
    Ok(json!({"id": broker.id.to_string(), "pid": broker.pid,
        "missing_shards": partitions.missing_shards, "partitions": rows,
        "clock_paused": connections.clock_paused,
        "clock_offsets": connections.clock_offsets.iter()
            .map(|(id, offset)| (id.to_string(), offset)).collect::<Vec<_>>() }))
}
