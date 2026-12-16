//! Topics of a deployment: the Topics reply and the requests that create
//! and delete a topic at run time.

use super::{count, list, read_text, text};
use crate::{TopicId, data::CodecError, layout::Reader};

/// The topics of the deployment as the answering broker holds them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Topics {
    /// Revision of the runtime topics the broker holds, as in
    /// [`super::Partitions`].
    pub revision: u64,
    /// Topics the deployment may create at run time; 0 when it creates
    /// none.
    pub max_topics: u32,
    /// Partitions those topics may have together.
    pub max_partitions: u32,
    /// Configured topics, then created ones.
    pub rows: Vec<TopicRow>,
}

/// One topic on the answering broker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicRow {
    /// The topic's ID.
    pub id: TopicId,
    /// The topic's name.
    pub name: String,
    /// Fixed partition count.
    pub partitions: u32,
    /// Where the topic comes from.
    pub origin: TopicOrigin,
    /// What the answering broker holds of it.
    pub state: TopicState,
    /// Its policy at creation.
    pub policy: TopicPolicy,
}

/// What a topic keeps and refuses. A zero means the limit or feature is
/// off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TopicPolicy {
    /// Retention age in seconds.
    pub retention_age_secs: u64,
    /// Retention limit on summed segment capacities per partition.
    pub retention_bytes: u64,
    /// Deduplication window in milliseconds.
    pub dedup_window_millis: u64,
    /// Deduplication identities per partition.
    pub dedup_entries: u64,
    /// Deduplication index bytes per partition.
    pub dedup_bytes: u64,
    /// Longest delay of a scheduled record in seconds.
    pub delay_secs: u64,
    /// Held scheduled records per partition.
    pub delay_entries: u64,
}

/// Where a topic comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TopicOrigin {
    /// The deployment's configuration. It cannot be deleted.
    Configured = 0,
    /// A request at run time.
    Created = 1,
}

/// What a broker holds of a topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TopicState {
    /// Some partition is not served yet.
    Creating = 0,
    /// Every partition is served.
    Ready = 1,
    /// Some partition is being removed.
    Deleting = 2,
    /// Every partition is gone; the ID is never used again.
    Deleted = 3,
}

/// A topic to create.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewTopic {
    /// The name clients look it up by.
    pub name: String,
    /// Fixed partition count.
    pub partitions: u32,
    /// Its policy.
    pub policy: TopicPolicy,
}

fn encode_policy(out: &mut Vec<u8>, policy: &TopicPolicy) {
    let values = [
        policy.retention_age_secs,
        policy.retention_bytes,
        policy.dedup_window_millis,
        policy.dedup_entries,
        policy.dedup_bytes,
        policy.delay_secs,
        policy.delay_entries,
    ];
    super::values(out, &values);
}

fn decode_policy(reader: &mut Reader<'_>) -> Result<TopicPolicy, CodecError> {
    Ok(TopicPolicy {
        retention_age_secs: reader.u64()?,
        retention_bytes: reader.u64()?,
        dedup_window_millis: reader.u64()?,
        dedup_entries: reader.u64()?,
        dedup_bytes: reader.u64()?,
        delay_secs: reader.u64()?,
        delay_entries: reader.u64()?,
    })
}

pub(super) fn encode_topics(out: &mut Vec<u8>, topics: &Topics) -> Result<(), CodecError> {
    out.extend_from_slice(&topics.revision.to_be_bytes());
    out.extend_from_slice(&topics.max_topics.to_be_bytes());
    out.extend_from_slice(&topics.max_partitions.to_be_bytes());
    count(out, topics.rows.len())?;
    for row in &topics.rows {
        out.extend_from_slice(row.id.as_bytes());
        text(out, &row.name)?;
        out.extend_from_slice(&row.partitions.to_be_bytes());
        out.push(row.origin as u8);
        out.push(row.state as u8);
        encode_policy(out, &row.policy);
    }
    Ok(())
}

pub(super) fn decode_topics(reader: &mut Reader<'_>) -> Result<Topics, CodecError> {
    Ok(Topics {
        revision: reader.u64()?,
        max_topics: reader.u32()?,
        max_partitions: reader.u32()?,
        rows: list(reader, |reader| {
            Ok(TopicRow {
                id: TopicId::from_bytes(reader.array()?),
                name: read_text(reader)?,
                partitions: reader.u32()?,
                origin: match reader.u8()? {
                    0 => TopicOrigin::Configured,
                    1 => TopicOrigin::Created,
                    _ => return Err(CodecError::Profile),
                },
                state: match reader.u8()? {
                    0 => TopicState::Creating,
                    1 => TopicState::Ready,
                    2 => TopicState::Deleting,
                    3 => TopicState::Deleted,
                    _ => return Err(CodecError::Profile),
                },
                policy: decode_policy(reader)?,
            })
        })?,
    })
}

pub(super) fn encode_new(out: &mut Vec<u8>, topic: &NewTopic) -> Result<(), CodecError> {
    text(out, &topic.name)?;
    out.extend_from_slice(&topic.partitions.to_be_bytes());
    encode_policy(out, &topic.policy);
    Ok(())
}

pub(super) fn decode_new(reader: &mut Reader<'_>) -> Result<NewTopic, CodecError> {
    Ok(NewTopic {
        name: read_text(reader)?,
        partitions: reader.u32()?,
        policy: decode_policy(reader)?,
    })
}
