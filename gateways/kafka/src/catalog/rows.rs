//! What the topics that a broker lists say: which of them a client may change,
//! and whether the deployment has room for more.

use super::{Refusal, Rights};
use crate::api::error;
use crate::topics::{Deletable, Growable};
use ozzy::TopicId;
use ozzy_proto::access::TopicRight;
use ozzy_proto::admin::{NewTopic, TopicOrigin, TopicRow, TopicState, Topics};
use ozzy_proto::group::MAX_PARTITIONS;

/// A topic that is served or on its way: not being deleted, nor deleted.
pub(super) fn live(row: &TopicRow) -> bool {
    matches!(row.state, TopicState::Creating | TopicState::Ready)
}

/// The row of a topic just created, until the broker is asked again.
pub(super) fn made(id: [u8; 16], new: &NewTopic) -> TopicRow {
    TopicRow {
        id: TopicId::from_bytes(id),
        name: new.name.clone(),
        partitions: new.partitions,
        origin: TopicOrigin::Created,
        state: TopicState::Creating,
        policy: new.policy,
    }
}

/// Why no topic has as many partitions as asked for.
pub(super) fn uncountable() -> Refusal {
    let message = format!("a topic has 1 to {MAX_PARTITIONS} partitions");
    (error::INVALID_PARTITIONS, message)
}

/// Why nothing is done to a topic `name` that there is not.
pub(super) fn unknown(name: &str) -> Refusal {
    let message = format!("no topic {name}");
    (error::UNKNOWN_TOPIC_OR_PARTITION, message)
}

/// Why a client without the right to does not manage topic `name`.
pub(super) fn not_managed(name: &str) -> Refusal {
    let message = format!("no right to manage topic {name}");
    (error::TOPIC_AUTHORIZATION_FAILED, message)
}

/// The topic `topic` names among `rows`, by ID if it gives one, if a client
/// with `rights` may manage it. The ID of a topic it has no right on counts
/// as no topic's.
pub(super) fn find<'r>(
    rows: &'r [TopicRow],
    topic: &Deletable<'_>,
    rights: &Rights,
) -> Result<&'r TopicRow, Refusal> {
    let refused = |name: &&str| !rights.allows(TopicRight::Manage, name);
    if let Some(name) = topic.name.filter(refused) {
        return Err(not_managed(name));
    }
    let named = |row: &&TopicRow| {
        let named = topic.id == [0; 16] && topic.name.is_some_and(|name| row.name == name);
        named || (*row.id.as_bytes() == topic.id && rights.knows(&row.name))
    };
    // A deleted topic may have had the name before.
    let row = rows.iter().filter(named).max_by_key(|row| live(row));
    let row = row.ok_or_else(|| match topic.name {
        _ if topic.id != [0; 16] => (error::UNKNOWN_TOPIC_ID, "no topic has that ID".into()),
        Some(name) => unknown(name),
        None => (error::INVALID_REQUEST, "the request names no topic".into()),
    })?;
    if refused(&&*row.name) {
        return Err(not_managed(&row.name));
    }
    if row.origin == TopicOrigin::Configured {
        let message = format!(
            "topic {} is the deployment's; only created topics change or go",
            row.name
        );
        return Err((error::POLICY_VIOLATION, message));
    }
    Ok(row)
}

/// The topic that `asked` names, and how many partitions it has from then on,
/// if the deployment has room for them besides `topics`.
pub(super) fn growing(
    asked: &Growable<'_>,
    topics: &Topics,
    rights: &Rights,
) -> Result<(TopicId, u32), Refusal> {
    let named = Deletable {
        name: Some(asked.name),
        id: [0; 16],
    };
    let row = find(&topics.rows, &named, rights)?;
    if !live(row) {
        return Err(unknown(asked.name));
    }
    let count = u32::try_from(asked.partitions).ok();
    let Some(count) = count.filter(|count| *count > row.partitions) else {
        let message = format!("topic {} has {} already", asked.name, row.partitions);
        return Err((error::INVALID_PARTITIONS, message));
    };
    if count as usize > MAX_PARTITIONS {
        return Err(uncountable());
    }
    if asked.assigned {
        let message = "the brokers place partitions themselves";
        return Err((error::INVALID_REPLICA_ASSIGNMENT, message.to_owned()));
    }
    fits(topics, count - row.partitions)?;
    Ok((row.id, count))
}

/// Whether the deployment has room for one more created topic with
/// `partitions`, besides `topics`.
pub(super) fn room(topics: &Topics, partitions: u32) -> Result<(), Refusal> {
    let max_topics = topics.max_topics;
    let refused = |message: String| Err((error::POLICY_VIOLATION, message));
    if max_topics == 0 {
        return refused("the deployment creates no topics at run time".into());
    }
    if created(topics).count() >= max_topics as usize {
        return refused(format!(
            "the deployment holds its {max_topics} created topics"
        ));
    }
    fits(topics, partitions)
}

/// Whether the deployment has room for this many more `partitions` of created
/// topics, besides those of `topics`.
pub(super) fn fits(topics: &Topics, partitions: u32) -> Result<(), Refusal> {
    let most = u64::from(topics.max_partitions);
    let used: u64 = created(topics).map(|row| u64::from(row.partitions)).sum();
    if used + u64::from(partitions) > most {
        let free = most.saturating_sub(used);
        let message = format!("{free} of {most} partitions for created topics are free");
        return Err((error::POLICY_VIOLATION, message));
    }
    Ok(())
}

/// The topics created at run time.
pub(super) fn created(topics: &Topics) -> impl Iterator<Item = &TopicRow> {
    let rows = topics.rows.iter();
    rows.filter(|row| row.origin == TopicOrigin::Created)
}
