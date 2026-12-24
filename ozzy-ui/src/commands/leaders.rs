//! Moving leaders from the command line. Each command ends once the new
//! leaders serve, so that a script can stop a broker after `drain`.

use super::{Brokers, brokers};
use crate::{
    client::COMMAND_TIMEOUT,
    cluster::Cluster,
    format::{self, plural},
    leaders::{Leaders, Step},
};
use ozzy_proto::NodeId;
use std::time::Duration;
use tokio::time::Instant;

/// How long a new leader may take to serve.
const WAIT: Duration = Duration::from_secs(10);
/// How often to look for it.
const LOOK: Duration = Duration::from_millis(50);

/// Why no broker may say that it leads a partition.
const UNKNOWN: &str = "an election runs, or a shard does not answer";

/// Have the broker called `to` lead `partition`.
pub(super) async fn move_leader(
    brokers: &Brokers,
    partition: &str,
    to: &str,
) -> Result<String, String> {
    let cluster = brokers.observe(&[]).await?;
    let id = broker(&cluster, to)?;
    let rows = cluster.partitions();
    let row = rows.iter().find(|row| row.label() == partition);
    let row = row.ok_or_else(|| format!("no partition {partition}, as in orders/0"))?;
    if row.leader() == Some(id) {
        return Ok(format!("{to} leads {partition} already"));
    }
    let mut choices = Leaders::new(&cluster).choices(row.group).into_iter();
    let step = choices.find(|step| step.to == id);
    let step = step.ok_or_else(|| {
        format!("{to} cannot lead {partition} now: it needs a copy that is up to date, and all brokers have to be asked")
    })?;
    let wrong = carry_out(brokers, &[step]).await;
    done(&wrong, format!("{to} leads {partition}"))
}

/// Have other brokers lead everything that the one called `name` leads. It
/// moves what it can, and fails if that is not all.
pub(super) async fn drain(brokers: &Brokers, name: &str) -> Result<String, String> {
    let unknown = |cluster: &Cluster| match broker(cluster, name) {
        Ok(id) => Leaders::new(cluster).unknown(Some(id)),
        Err(_) => Vec::new(),
    };
    let (cluster, unknown) = brokers.settled(unknown).await?;
    let mut leaders = Leaders::new(&cluster);
    let stuck = leaders.drain(broker(&cluster, name)?);
    let steps = leaders.steps(&cluster);
    let mut wrong = carry_out(brokers, &steps).await;
    if !stuck.is_empty() {
        let stuck = format::some(&stuck);
        wrong.push(format!(
            "{name} still leads {stuck}: no other broker can now"
        ));
    }
    if !unknown.is_empty() {
        let unknown = format::some(&unknown);
        wrong.push(format!("{name} may still lead {unknown}: {UNKNOWN}"));
    }
    let count = plural(steps.len(), "partition");
    done(&wrong, format!("{name} leads nothing; moved {count}"))
}

/// Have every broker lead as many partitions as the others. It moves what it
/// can, and fails if they stay uneven.
pub(super) async fn balance(brokers: &Brokers) -> Result<String, String> {
    let unknown = |cluster: &Cluster| Leaders::new(cluster).unknown(None);
    let (cluster, unknown) = brokers.settled(unknown).await?;
    let mut leaders = Leaders::new(&cluster);
    leaders.balance();
    let steps = leaders.steps(&cluster);
    let mut wrong = carry_out(brokers, &steps).await;
    if let Some((uneven, why)) = leaders.uneven(&cluster) {
        wrong.push(format!("{uneven}. It cannot lead more now: {why}"));
    }
    if !unknown.is_empty() {
        let unknown = format::some(&unknown);
        wrong.push(format!("nobody says who leads {unknown}: {UNKNOWN}"));
    }
    let count = plural(steps.len(), "partition");
    done(
        &wrong,
        format!("the leaders are spread evenly; moved {count}"),
    )
}

/// `text`, unless something is `wrong`.
fn done(wrong: &[String], text: String) -> Result<String, String> {
    if wrong.is_empty() {
        Ok(text)
    } else {
        Err(wrong.join("\n"))
    }
}

fn broker(cluster: &Cluster, name: &str) -> Result<NodeId, String> {
    let mut brokers = cluster.brokers().iter();
    let found = brokers.find(|(broker, _)| broker == name);
    found
        .map(|(_, id)| *id)
        .ok_or_else(|| format!("no broker {name}"))
}

/// Take `steps`, and wait until the new leaders serve. Returns why partitions
/// did not move. One that its leader does not hand over holds up no other.
async fn carry_out(brokers: &Brokers, steps: &[Step]) -> Vec<String> {
    let mut wrong = Vec::new();
    let mut moving = Vec::new();
    for step in steps {
        let asked = brokers.at(step.from);
        match brokers::ask(asked, &step.request(), COMMAND_TIMEOUT).await {
            Ok(_) => moving.push(step),
            Err(error) => wrong.push(format!("{}: {error}", step.partition)),
        }
    }
    let deadline = Instant::now() + WAIT;
    while !moving.is_empty() && Instant::now() < deadline {
        tokio::time::sleep(LOOK).await;
        // A broker that does not answer now may at the next look.
        let mut cluster = brokers.cluster();
        brokers.ask_all(&mut cluster, &[]).await;
        let rows = cluster.partitions();
        moving.retain(|step| {
            let mut rows = rows.iter();
            let row = rows.find(|row| row.group == step.group);
            let there = row.is_some_and(|row| {
                let best = row.best().filter(|best| best.leads() && best.status.ready);
                best.and_then(|best| best.broker()) == Some(step.to)
            });
            !there
        });
    }
    let kept = moving.iter().map(|step| &step.partition);
    wrong.extend(kept.map(|partition| format!("{partition}: the new leader does not serve yet")));
    wrong
}
