//! Pure whole-segment retention decisions. Selection is a target, never deletion
//! authority: the owner first confirms retry floors/trim and selects a checkpoint.

use ozzy_journal::operation::RetentionPolicy;
use ozzy_proto::Offset;

/// Validated summary of one selected segment, in physical history order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Segment {
    /// Physical segment generation.
    pub id: u64,
    /// Allocated capacity, including unused space and framing.
    pub capacity: u64,
    /// Active segments cannot be retired.
    pub sealed: bool,
    /// Last canonical operation covered by this segment.
    pub last_operation: u64,
    /// Exclusive partition record end through this segment.
    pub record_end: Offset,
    /// Maximum broker append time; clocks need not increase with offsets.
    pub newest_append_millis: Option<u64>,
}

/// One bounded prefix decision, to be rechecked against the owner's generation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Plan {
    /// Oldest sealed generations eligible after checkpoint publication.
    pub retire: Vec<u64>,
    /// Exclusive record floor through that prefix; used only when it is nonempty.
    pub record_floor: Offset,
    /// Exclusive operation floor through the proposed sealed prefix.
    pub operation_floor: u64,
    /// Selected capacities after the proposed prefix retirement.
    pub selected_bytes: u64,
    /// Seal an aged, fully committed active segment before a subsequent plan.
    pub roll_active: bool,
    /// Milliseconds until the age target could take a segment or roll the
    /// active one, if there is such a target. Zero if it could any time.
    pub expires_in: Option<u64>,
    /// The first sealed segment a target would retire but held records keep.
    /// Carrying them forward frees it.
    pub carry: Option<Carry>,
}

impl Segment {
    /// Milliseconds until all its records are `age` old. Zero if a sealed one
    /// does not tell. An active one without records could get one now.
    fn expires_in(&self, age: u64, now: u64) -> u64 {
        match self.newest_append_millis {
            Some(newest) => newest.saturating_add(age).saturating_sub(now),
            None if self.sealed => 0,
            None => age,
        }
    }
}

/// A segment to free by carrying its held records forward.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Carry {
    /// Exclusive operation end of the segment.
    pub end: u64,
    /// Its age expired; otherwise only the byte target retires it.
    pub expired: bool,
    /// Its allocated capacity.
    pub capacity: u64,
}

/// What a plan must keep, and what the partition's owner gave up.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Kept {
    /// Highest committed operation; segments past it stay.
    pub committed_operation: u64,
    /// Oldest operation still holding a scheduled record; its segment and
    /// every later one stay.
    pub held_operation: Option<u64>,
    /// Committed record floor of a partition its owner trims. A sealed
    /// segment whose records all lie below it retires without a target.
    pub trimmed: Option<Offset>,
}

/// Invalid summaries, limits, or capacity arithmetic.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid retention segment summaries or budget")]
pub struct PlanError;

impl Plan {
    /// Age and byte targets and the owner's trim independently expire the
    /// oldest prefix. Newer timestamps or protected accepted operations stop
    /// age-based retirement. A segment holding the held operation or later
    /// stops both targets; when one would retire it, it is the carry target.
    /// Without a trusted `now` the age target and the age roll are off; the
    /// byte target still works.
    pub fn select(
        segments: &[Segment],
        policy: RetentionPolicy,
        now: Option<u64>,
        kept: Kept,
        maximum_segments: usize,
    ) -> Result<Self, PlanError> {
        let committed_operation = kept.committed_operation;
        let active = active(segments, maximum_segments)?;
        let mut selected_bytes = segments.iter().try_fold(0u64, |total, segment| {
            total.checked_add(segment.capacity).ok_or(PlanError)
        })?;
        let age = policy.max_age_millis;
        let expires_in = |segment: &Segment| Some(segment.expires_in(age?.get(), now?));
        let expired = |segment: &Segment| expires_in(segment) == Some(0);
        let mut retire = Vec::new();
        let mut record_floor = Offset::ZERO;
        let mut operation_floor = 0;
        let mut carry = None;
        for segment in segments.iter().take(maximum_segments) {
            if !segment.sealed || segment.last_operation > committed_operation {
                break;
            }
            let oversized = policy
                .max_bytes
                .is_some_and(|limit| selected_bytes > limit.get());
            let aged = expired(segment);
            let trimmed = kept
                .trimmed
                .is_some_and(|floor| segment.record_end <= floor);
            if !oversized && !aged && !trimmed {
                break;
            }
            if kept
                .held_operation
                .is_some_and(|operation| segment.last_operation >= operation)
            {
                carry = Some(Carry {
                    end: segment.last_operation.checked_add(1).ok_or(PlanError)?,
                    expired: aged,
                    capacity: segment.capacity,
                });
                break;
            }
            selected_bytes -= segment.capacity;
            record_floor = segment.record_end;
            operation_floor = segment.last_operation.checked_add(1).ok_or(PlanError)?;
            retire.push(segment.id);
        }
        Ok(Self {
            retire,
            expires_in: age.map(|_| {
                let next = [segments.first(), Some(active)].into_iter().flatten();
                next.filter_map(expires_in).min().unwrap_or(0)
            }),
            record_floor,
            operation_floor,
            selected_bytes,
            roll_active: active.newest_append_millis.is_some()
                && expired(active)
                && active.last_operation <= committed_operation,
            carry,
        })
    }
}

/// The active segment, after `segments` and `maximum_segments` are checked.
fn active(segments: &[Segment], maximum_segments: usize) -> Result<&Segment, PlanError> {
    let active = segments.last().ok_or(PlanError)?;
    if maximum_segments == 0
        || active.sealed
        || segments.iter().any(|segment| segment.capacity == 0)
        || segments.windows(2).any(|pair| {
            matches!(pair, [left, right] if !left.sealed
                || left.id >= right.id
                || left.last_operation > right.last_operation
                || left.record_end > right.record_end)
        })
    {
        return Err(PlanError);
    }
    Ok(active)
}
