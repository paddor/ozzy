//! Partition rows of a Partitions reply: replication status, the committed
//! log, and consumer groups with their cursors.

use super::fields::{count, flag, list, read_text, text, values};
use crate::{ConsumerGroupId, ConsumerMemberId, GroupId, NodeId, data::CodecError, layout::Reader};
use std::num::NonZeroU64;

/// Status of the local partitions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partitions {
    /// Milliseconds since the broker started, when the shards were asked.
    pub uptime_ms: u64,
    /// Shards that did not answer in time; their partitions are missing.
    pub missing_shards: u32,
    /// Revision of the runtime topics the broker holds. It changes when a
    /// topic or one of its partitions comes, becomes ready, or goes: ask
    /// for the broker facts and the topics again.
    pub topics: u64,
    /// The broker lost stores, and does not hold everything yet that it may
    /// have voted in.
    pub replacing: bool,
    /// One row per answered partition.
    pub rows: Vec<PartitionStatus>,
}

/// One partition's status on the answering broker. Positions are canonical
/// operation numbers; only [`PartitionLog`] has record offsets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionStatus {
    /// Replication group.
    pub group: GroupId,
    /// Replication mode and phase.
    pub state: PartitionState,
    /// The partition serves clients.
    pub ready: bool,
    /// A journal action is outstanding.
    pub disk_pending: bool,
    /// Election view.
    pub view: u64,
    /// Best-known leader.
    pub leader: Option<NodeId>,
    /// Highest validated contiguous operation.
    pub accepted: u64,
    /// Highest confirmed operation.
    pub committed: u64,
    /// Highest operation applied to partition state.
    pub applied: u64,
    /// Accepted operations awaiting application.
    pub pending_operations: u64,
    /// Body bytes those operations retain.
    pub pending_body_bytes: u64,
    /// File bytes that cleanup removed since the partition opened.
    pub reclaimed_bytes: u64,
    /// Highest operation in a fully written journal group.
    pub written: u64,
    /// Highest operation a journal sync covers.
    pub durable: u64,
    /// Highest commit the leader announced, as this broker knows it.
    pub leader_commit: u64,
    /// Leader only: each follower and the highest operation it acknowledged.
    pub followers: Vec<(NodeId, u64)>,
    /// Committed state; absent while the partition's journal is busy.
    pub log: Option<PartitionLog>,
}

/// A partition's replication mode and phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionState {
    /// Single-broker partition.
    Local,
    /// Three-broker partition in normal replication.
    Normal,
    /// Three-broker partition in a view change, installation, or recovery.
    Electing,
    /// This copy lacks records that its leader retired. It takes the leader's
    /// checkpoint, or has to wait for something before it can.
    CatchingUp(Option<CheckpointWait>),
}

/// What a copy waits for before it can take a checkpoint. It keeps the log it
/// has and tries again by itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointWait {
    /// Room on its device for a second log beside the old one.
    Room,
    /// Memory for the checkpoint.
    Memory,
    /// A checkpoint that it can take: the last one exceeds its limits or has
    /// another schema.
    Unfit,
}

/// Every state, at its place on the wire.
const STATES: [PartitionState; 7] = [
    PartitionState::Local,
    PartitionState::Normal,
    PartitionState::Electing,
    PartitionState::CatchingUp(None),
    PartitionState::CatchingUp(Some(CheckpointWait::Room)),
    PartitionState::CatchingUp(Some(CheckpointWait::Memory)),
    PartitionState::CatchingUp(Some(CheckpointWait::Unfit)),
];

/// A partition's committed records and consumer groups.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionLog {
    /// Earliest retained record offset.
    pub first_offset: u64,
    /// Offset the next record gets.
    pub next_offset: u64,
    /// Open producer sessions.
    pub producers: u32,
    /// Retention age limit in milliseconds; `None` keeps records of any age.
    pub retention_age_millis: Option<NonZeroU64>,
    /// Retention limit on summed segment capacities; `None` keeps any size.
    pub retention_bytes: Option<NonZeroU64>,
    /// Retention policy revision, 1 at creation.
    pub policy_revision: u64,
    /// Journal segments; 0 while the journal is being installed.
    pub segments: u32,
    /// Summed segment capacities, the size `retention_bytes` limits.
    pub segment_bytes: u64,
    /// Segments that a storage check found damaged on this broker's device.
    pub damaged_segments: u32,
    /// Retained deduplication identities.
    pub dedup_entries: u64,
    /// Deduplication identity limit; `None` without deduplication.
    pub dedup_limit: Option<NonZeroU64>,
    /// Consumer groups this partition coordinates.
    pub groups: Vec<GroupStatus>,
    /// Consumer groups reading this partition.
    pub cursors: Vec<GroupCursor>,
}

/// A consumer group's committed plan on its coordinator partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupStatus {
    /// Group incarnation; a recreated name gets a new one.
    pub id: ConsumerGroupId,
    /// Group name, unique within the topic.
    pub name: String,
    /// Committed plan revision.
    pub revision: u64,
    /// Members and the client each runs on.
    pub members: Vec<(ConsumerMemberId, NodeId)>,
}

/// A consumer group's position on one partition it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupCursor {
    /// Group incarnation.
    pub group: ConsumerGroupId,
    /// Active owner; absent when revoked or never assigned.
    pub member: Option<ConsumerMemberId>,
    /// Exclusive committed offset; absent before the first progress.
    pub offset: Option<u64>,
}

const READY: u8 = 1;
const DISK_PENDING: u8 = 2;
const LEADER: u8 = 4;
const LOG: u8 = 8;
const MEMBER: u8 = 1;
const OFFSET: u8 = 2;

pub(super) fn encode(out: &mut Vec<u8>, partitions: &Partitions) -> Result<(), CodecError> {
    out.extend_from_slice(&partitions.uptime_ms.to_be_bytes());
    out.extend_from_slice(&partitions.missing_shards.to_be_bytes());
    out.extend_from_slice(&partitions.topics.to_be_bytes());
    out.push(u8::from(partitions.replacing));
    count(out, partitions.rows.len())?;
    for row in &partitions.rows {
        encode_status(out, row)?;
    }
    Ok(())
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Partitions, CodecError> {
    let uptime_ms = reader.u64()?;
    let missing_shards = reader.u32()?;
    let topics = reader.u64()?;
    let replacing = flag(reader)?;
    let rows = list(reader, decode_status)?;
    Ok(Partitions {
        uptime_ms,
        missing_shards,
        topics,
        replacing,
        rows,
    })
}

fn encode_status(out: &mut Vec<u8>, row: &PartitionStatus) -> Result<(), CodecError> {
    let flags = flags(&[
        (row.ready, READY),
        (row.disk_pending, DISK_PENDING),
        (row.leader.is_some(), LEADER),
        (row.log.is_some(), LOG),
    ]);
    out.extend_from_slice(row.group.as_bytes());
    let state = STATES.iter().position(|state| *state == row.state);
    out.push(state.map_or(u8::MAX, |state| state as u8));
    out.push(flags);
    out.extend_from_slice(&row.view.to_be_bytes());
    // These bytes are there without a leader too. The flag says what they mean.
    out.extend_from_slice(row.leader.unwrap_or(NodeId::from_bytes([0; 16])).as_bytes());
    values(
        out,
        &[
            row.accepted,
            row.committed,
            row.applied,
            row.pending_operations,
            row.pending_body_bytes,
            row.reclaimed_bytes,
            row.written,
            row.durable,
            row.leader_commit,
        ],
    );
    count(out, row.followers.len())?;
    for (id, acknowledged) in &row.followers {
        out.extend_from_slice(id.as_bytes());
        out.extend_from_slice(&acknowledged.to_be_bytes());
    }
    if let Some(log) = &row.log {
        encode_log(out, log)?;
    }
    Ok(())
}

/// Limits that are `None` go out as zero, which no limit can be.
fn encode_log(out: &mut Vec<u8>, log: &PartitionLog) -> Result<(), CodecError> {
    out.extend_from_slice(&log.first_offset.to_be_bytes());
    out.extend_from_slice(&log.next_offset.to_be_bytes());
    out.extend_from_slice(&log.producers.to_be_bytes());
    values(
        out,
        &[
            log.retention_age_millis.map_or(0, NonZeroU64::get),
            log.retention_bytes.map_or(0, NonZeroU64::get),
            log.policy_revision,
        ],
    );
    out.extend_from_slice(&log.segments.to_be_bytes());
    out.extend_from_slice(&log.segment_bytes.to_be_bytes());
    out.extend_from_slice(&log.damaged_segments.to_be_bytes());
    values(
        out,
        &[
            log.dedup_entries,
            log.dedup_limit.map_or(0, NonZeroU64::get),
        ],
    );
    count(out, log.groups.len())?;
    for group in &log.groups {
        out.extend_from_slice(group.id.as_bytes());
        text(out, &group.name)?;
        out.extend_from_slice(&group.revision.to_be_bytes());
        count(out, group.members.len())?;
        for (member, node) in &group.members {
            out.extend_from_slice(member.as_bytes());
            out.extend_from_slice(node.as_bytes());
        }
    }
    count(out, log.cursors.len())?;
    for cursor in &log.cursors {
        let flags = flags(&[
            (cursor.member.is_some(), MEMBER),
            (cursor.offset.is_some(), OFFSET),
        ]);
        out.extend_from_slice(cursor.group.as_bytes());
        out.push(flags);
        if let Some(member) = cursor.member {
            out.extend_from_slice(member.as_bytes());
        }
        if let Some(offset) = cursor.offset {
            out.extend_from_slice(&offset.to_be_bytes());
        }
    }
    Ok(())
}

fn decode_status(reader: &mut Reader<'_>) -> Result<PartitionStatus, CodecError> {
    let group = GroupId::from_bytes(reader.array()?);
    let state = STATES.get(usize::from(reader.u8()?));
    let state = *state.ok_or(CodecError::Profile)?;
    let flags = reader.u8()?;
    if flags & !(READY | DISK_PENDING | LEADER | LOG) != 0 {
        return Err(CodecError::Profile);
    }
    let view = reader.u64()?;
    let leader = NodeId::from_bytes(reader.array()?);
    Ok(PartitionStatus {
        group,
        state,
        ready: flags & READY != 0,
        disk_pending: flags & DISK_PENDING != 0,
        view,
        leader: (flags & LEADER != 0).then_some(leader),
        accepted: reader.u64()?,
        committed: reader.u64()?,
        applied: reader.u64()?,
        pending_operations: reader.u64()?,
        pending_body_bytes: reader.u64()?,
        reclaimed_bytes: reader.u64()?,
        written: reader.u64()?,
        durable: reader.u64()?,
        leader_commit: reader.u64()?,
        followers: list(reader, |reader| {
            Ok((NodeId::from_bytes(reader.array()?), reader.u64()?))
        })?,
        log: if flags & LOG == 0 {
            None
        } else {
            Some(decode_log(reader)?)
        },
    })
}

fn decode_log(reader: &mut Reader<'_>) -> Result<PartitionLog, CodecError> {
    Ok(PartitionLog {
        first_offset: reader.u64()?,
        next_offset: reader.u64()?,
        producers: reader.u32()?,
        retention_age_millis: NonZeroU64::new(reader.u64()?),
        retention_bytes: NonZeroU64::new(reader.u64()?),
        policy_revision: reader.u64()?,
        segments: reader.u32()?,
        segment_bytes: reader.u64()?,
        damaged_segments: reader.u32()?,
        dedup_entries: reader.u64()?,
        dedup_limit: NonZeroU64::new(reader.u64()?),
        groups: list(reader, |reader| {
            Ok(GroupStatus {
                id: ConsumerGroupId::from_bytes(reader.array()?),
                name: read_text(reader)?,
                revision: reader.u64()?,
                members: list(reader, |reader| {
                    Ok((
                        ConsumerMemberId::from_bytes(reader.array()?),
                        NodeId::from_bytes(reader.array()?),
                    ))
                })?,
            })
        })?,
        cursors: list(reader, |reader| {
            let group = ConsumerGroupId::from_bytes(reader.array()?);
            let flags = reader.u8()?;
            if flags & !(MEMBER | OFFSET) != 0 {
                return Err(CodecError::Profile);
            }
            Ok(GroupCursor {
                group,
                member: if flags & MEMBER == 0 {
                    None
                } else {
                    Some(ConsumerMemberId::from_bytes(reader.array()?))
                },
                offset: if flags & OFFSET == 0 {
                    None
                } else {
                    Some(reader.u64()?)
                },
            })
        })?,
    })
}

/// A flag byte with each `flag` whose condition holds.
fn flags(flags: &[(bool, u8)]) -> u8 {
    flags
        .iter()
        .filter(|(set, _)| *set)
        .fold(0, |flags, (_, flag)| flags | flag)
}
