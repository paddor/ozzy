//! One reader's position across a shared live stream and an ordered replay path.
//!
//! The live stream is loss-tolerant and shared by every reader of a partition.
//! The replay path is the reader's own exact-offset subscription. This cursor
//! decides, per message, what is delivered and which path is active. The
//! adapter owns payloads, sockets, sources, and local capacity; it retains one
//! held publication, pauses live reads while [`LiveCursor::is_paused`], and
//! keeps its replay subscription equal to [`LiveCursor::replay`]. An accepted
//! replay that stays silent short of the records it must deliver lost its final
//! message.

use std::time::Duration;

use super::LiveProgress;

/// The replay subscription the adapter must hold open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Replay {
    /// Exact start offset of a fresh subscription generation.
    pub from: u64,
    /// Records the replay path may still deliver; none while no publication is held.
    pub limit: Option<u64>,
}

/// Decision for one publication read from the live stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Publication {
    /// Every record was delivered before. Drop the message.
    Drop,
    /// Deliver the records after the first `skip`.
    Deliver {
        /// Already delivered records to omit from this publication.
        skip: u64,
    },
    /// Records are missing before this message. Retain it and pause live reads.
    Hold,
}

/// Decision for one contiguous message from the replay path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replayed {
    /// Live delivery already brought every record. Drop the message.
    Ignore,
    /// Deliver the records after the first `skip`. Replay continues.
    Deliver {
        /// Records that live delivery already brought.
        skip: u64,
    },
    /// Deliver the records after the first `skip`, then the held publication
    /// after its first `held` records, or release it when none remain. Resume
    /// live reads.
    DeliverThenHeld {
        /// Records that live delivery already brought.
        skip: u64,
        /// Prefix to omit from the held publication; none means it is obsolete.
        held: Option<u64>,
    },
}

/// The adapter violated this cursor's contract. No state changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CursorError {
    /// A publication was read while another one is held.
    #[error("live reads must pause while a publication is held")]
    Paused,
    /// A message was empty or its offsets overflow.
    #[error("empty or overflowing record range")]
    Range,
    /// Replay records start after the cursor.
    #[error("replay records are not contiguous with the cursor")]
    Replay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// The replay path delivers, and so may the live stream. A held
    /// publication bounds it.
    Replay { held: Option<(u64, u64)> },
    /// Only the live stream delivers. No replay subscription exists.
    Live,
}

/// An accepted replay subscription the cursor waits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Accepted {
    /// Confirmed end when the broker accepted it.
    end: u64,
    /// When it was accepted or last delivered.
    heard: Duration,
}

/// Live delivery is silent after this many quiet intervals without progress.
/// Replay then brings a final publication that was lost. Losses are rare, so
/// this is longer than a replay's own wait: a partition whose records come
/// seconds apart would otherwise get each of them over both paths.
pub const LIVE_QUIETS: u32 = 20;

/// Silent replays probe again after `quiet` times 2 to this power at most.
const MAX_PROBE_DOUBLINGS: u32 = 6;

/// A replay is silent after this many times its pace. A probe makes the broker
/// drop what it was about to send and read it again, so a busy broker with many
/// partitions to serve must not look like a lost message.
const PACES: u32 = 4;

/// Publications in a row, without live silence between them, that end replay.
/// Where records are rarer, every one would cancel the replay subscription and
/// the silence after it would open another: four messages, and a read from the
/// log, for each record. Such a partition keeps replay open and gets each
/// record over both paths.
pub const LIVE_RUN: u32 = 8;

/// Exact-offset delivery over both paths. No record is skipped or repeated.
#[derive(Debug)]
pub struct LiveCursor {
    next: u64,
    state: State,
    progress: LiveProgress,
    /// How long an accepted replay may stay silent, unless its pace is slower.
    quiet: Duration,
    accepted: Option<Accepted>,
    /// How long replay lately took to bring history that was there. The longest
    /// counts, and each later message takes an eighth off it.
    pace: Duration,
    /// Consecutive replay probes without delivered records.
    probes: u32,
    /// Publications in a row without silence between them, during replay.
    run: u32,
}

impl LiveCursor {
    /// Start in replay at an exact offset. Subscribe to the live stream first.
    /// After [`LIVE_QUIETS`] times `quiet` without live progress, replay probes
    /// for a lost final publication.
    pub const fn new(start: u64, quiet: Duration) -> Self {
        Self {
            next: start,
            state: State::Replay { held: None },
            progress: LiveProgress::new(quiet.saturating_mul(LIVE_QUIETS)),
            quiet,
            accepted: None,
            pace: Duration::ZERO,
            probes: 0,
            run: 0,
        }
    }

    /// The broker accepted the replay subscription at [`Self::next`] with
    /// history confirmed up to `end`. Ignored once live delivery resumed.
    pub fn accepted(&mut self, end: u64, now: Duration) {
        if matches!(self.state, State::Replay { .. }) {
            self.accepted = Some(Accepted { end, heard: now });
        }
    }

    /// First offset not yet delivered.
    pub const fn next(&self) -> u64 {
        self.next
    }

    /// Live reads stay paused while one publication is held.
    pub const fn is_paused(&self) -> bool {
        matches!(self.state, State::Replay { held: Some(_) })
    }

    /// Required replay subscription. None means it must be canceled.
    pub fn replay(&self) -> Option<Replay> {
        match self.state {
            State::Replay { held } => Some(Replay {
                from: self.next,
                limit: held.map(|(first, _)| first.saturating_sub(self.next)),
            }),
            State::Live => None,
        }
    }

    /// One publication of `records` records starting at offset `first`.
    /// Publications without a gap prove that the live stream covers the cursor
    /// from here on, even when every record is a duplicate. Replay ends once
    /// several came without silence between them.
    pub fn publication(
        &mut self,
        first: u64,
        records: u64,
        now: Duration,
    ) -> Result<Publication, CursorError> {
        let end = end(first, records)?;
        if self.is_paused() {
            return Err(CursorError::Paused);
        }
        if first > self.next {
            self.state = State::Replay {
                held: Some((first, records)),
            };
            return Ok(Publication::Hold);
        }
        if self.state != State::Live {
            let silent = self.progress.silent_at().is_none_or(|at| now >= at);
            self.run = if silent {
                1
            } else {
                self.run.saturating_add(1)
            };
            if self.run >= LIVE_RUN {
                self.go_live(now);
            }
        }
        if end <= self.next {
            if self.state != State::Live {
                self.progress.advanced(end, now);
            }
            return Ok(Publication::Drop);
        }
        let skip = self.next - first;
        self.next = end;
        self.progress.advanced(end, now);
        Ok(Publication::Deliver { skip })
    }

    /// One replay message of `records` records starting at offset `first`,
    /// which live delivery may have overtaken.
    pub fn replayed(
        &mut self,
        first: u64,
        records: u64,
        now: Duration,
    ) -> Result<Replayed, CursorError> {
        let end = end(first, records)?;
        let State::Replay { held } = self.state else {
            return Ok(Replayed::Ignore);
        };
        if first > self.next {
            return Err(CursorError::Replay);
        }
        self.probes = 0;
        if let Some(accepted) = &mut self.accepted {
            if self.next < accepted.end {
                let took = now.saturating_sub(accepted.heard);
                self.pace = took.max(self.pace * 7 / 8);
            }
            accepted.heard = now;
        }
        if end <= self.next {
            return Ok(Replayed::Ignore);
        }
        let skip = self.next - first;
        self.next = end;
        let Some((held_first, held_records)) = held else {
            return Ok(Replayed::Deliver { skip });
        };
        if end < held_first {
            return Ok(Replayed::Deliver { skip });
        }
        let past = end - held_first;
        self.next = end.max(held_first + held_records);
        self.go_live(now);
        Ok(Replayed::DeliverThenHeld {
            skip,
            held: (past < held_records).then_some(past),
        })
    }

    /// The adapter had no room for a publication. True when that ended live
    /// delivery, so replay must bring what it held. A replay still open
    /// brings it anyway.
    pub fn lost(&mut self) -> bool {
        let live = self.state == State::Live;
        if live {
            self.state = State::Replay { held: None };
        }
        live
    }

    /// True when the adapter must subscribe to replay again from
    /// [`Self::next`]: live delivery was silent for too long and returns to
    /// replay, or an accepted replay stayed silent short of its
    /// confirmed end or a held publication and must be dropped first. The
    /// replay wait is the quiet interval, or longer where replay brings its
    /// messages slowly. It doubles, up to 64 times the quiet interval, until
    /// replay delivers again.
    pub fn tick(&mut self, now: Duration) -> bool {
        if self.deadline().is_none_or(|deadline| now < deadline) {
            return false;
        }
        match self.state {
            State::Live => self.state = State::Replay { held: None },
            State::Replay { .. } => {
                self.accepted = None;
                self.probes = self.probes.saturating_add(1);
            }
        }
        true
    }

    /// Earliest time at which [`LiveCursor::tick`] can return true.
    pub fn deadline(&self) -> Option<Duration> {
        match self.state {
            State::Live => self.progress.silent_at(),
            State::Replay { held } => {
                let accepted = self.accepted?;
                let end = held.map_or(accepted.end, |(first, _)| first.max(accepted.end));
                let first = self.quiet.max(self.pace.saturating_mul(PACES));
                let wait = first
                    .saturating_mul(1 << self.probes.min(MAX_PROBE_DOUBLINGS))
                    .min(self.quiet.saturating_mul(1 << MAX_PROBE_DOUBLINGS));
                (self.next < end).then(|| accepted.heard.saturating_add(wait))
            }
        }
    }

    /// The log's authority changed. Release any held publication and replay
    /// from the cursor under the new source.
    pub fn source_changed(&mut self) {
        self.state = State::Replay { held: None };
        self.progress.reset();
        self.accepted = None;
        self.probes = 0;
        self.run = 0;
    }

    /// Entering live delivery restarts the silence clock: a publication arrived.
    fn go_live(&mut self, now: Duration) {
        self.state = State::Live;
        self.accepted = None;
        self.probes = 0;
        self.run = 0;
        self.progress.reset();
        self.progress.advanced(self.next, now);
    }
}

fn end(first: u64, records: u64) -> Result<u64, CursorError> {
    match first.checked_add(records) {
        Some(end) if records != 0 => Ok(end),
        _ => Err(CursorError::Range),
    }
}

#[cfg(test)]
mod tests;
