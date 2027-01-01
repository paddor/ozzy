//! The shard's storage check. Records that nobody reads for months can be
//! damaged on their device meanwhile, and the next to notice would be a restart
//! or a recovery that needs them, when the other copies may be gone too. So the
//! shard reads its sealed segments again from time to time, one partition after
//! the other, and says what is no longer as it was written.

use super::{Context, Duration, GroupId, PartitionActors, Poll};
use crate::StorageCheckPace;
use ozzy_runtime::profiling::{self, Level};
use ozzy_runtime::replica_actor::Stored;
use ozzy_runtime::replica_journal::{JournalCompletion, StorageCheck as Step};
use std::pin::Pin;

/// One step reads about this much, so that a write waits for one read at most.
const STEP: u64 = 256 * 1024;
/// Wait before a step that a partition did not take is tried again.
const AGAIN: Duration = Duration::from_secs(1);
/// Give a partition up until the next pass once it took no step for this long.
const PATIENCE: u32 = 60;
/// Wait between two partitions. Most of a shard's may have nothing to check.
const NEXT: Duration = Duration::from_millis(5);

pub(super) struct StorageCheck {
    pace: StorageCheckPace,
    /// When to go on, or to start the next pass.
    due: Duration,
    /// `None` between two passes.
    pass: Option<Pass>,
    /// The read in flight. `due` does not count meanwhile.
    step: Option<JournalCompletion<Step>>,
}

/// One pass over the partitions that the shard had when it began.
struct Pass {
    began: Duration,
    /// Those still to check. The last one is next.
    left: Vec<GroupId>,
    /// Whether that one's turn has begun.
    begun: bool,
    /// How many steps in a row it did not take.
    refused: u32,
    segments: u64,
    bytes: u64,
    damaged: u64,
}

impl StorageCheck {
    /// The first pass begins one interval after the start, which checks
    /// everything itself.
    pub(super) const fn new(pace: StorageCheckPace) -> Self {
        Self {
            due: pace.interval,
            pace,
            pass: None,
            step: None,
        }
    }

    /// Go on with the pass, or begin one with the partitions of `groups`.
    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        now: Duration,
        actors: &mut PartitionActors,
        groups: impl Fn() -> Vec<GroupId>,
    ) {
        loop {
            if let Some(step) = &mut self.step {
                let Poll::Ready(done) = Pin::new(step).poll(cx) else {
                    return;
                };
                self.step = None;
                self.stepped(done.map_err(|error| error.to_string()), now, actors);
            }
            if now < self.due {
                return;
            }
            let pass = self.pass.get_or_insert_with(|| Pass::new(now, groups()));
            let Some(&group) = pass.left.last() else {
                pass.report();
                self.due = pass.began.saturating_add(self.pace.interval).max(now);
                self.pass = None;
                return;
            };
            match Stored::of(actors, group).map(|mut it| it.check(!pass.begun, STEP)) {
                Some(Ok(step)) => {
                    pass.begun = true;
                    self.step = Some(step);
                }
                Some(Err(busy)) => self.stepped(Err(busy.to_string()), now, actors),
                None => self.next(now),
            }
        }
    }

    /// When it has to be polled again without a wakeup.
    pub(super) fn next_deadline(&self) -> Option<Duration> {
        self.step.is_none().then_some(self.due)
    }

    /// Take in the result of a step. A partition that refuses one is asked again,
    /// but not for longer than its `PATIENCE`.
    fn stepped(&mut self, done: Result<Step, String>, now: Duration, actors: &mut PartitionActors) {
        let Some(pass) = &mut self.pass else {
            return;
        };
        let Some(&group) = pass.left.last() else {
            return;
        };
        let read = match done {
            Ok(Step::End) => return self.next(now),
            Ok(Step::Part { bytes }) => bytes,
            Ok(Step::Segment { id, bytes, damage }) => {
                pass.segments += 1;
                if let Some(damage) = damage {
                    pass.damaged += 1;
                    if let Some(stored) = Stored::of(actors, group) {
                        let message = damaged(&stored, id, &damage.to_string());
                        profiling::log(Level::Error, &message);
                    }
                }
                bytes
            }
            Err(error) => {
                pass.refused += 1;
                if pass.refused < PATIENCE {
                    self.due = now.saturating_add(AGAIN);
                    return;
                }
                let name = Stored::of(actors, group).map_or("?", |stored| stored.name);
                let message = format!(
                    "partition {name}: the storage check leaves it out until the next one: {error}"
                );
                profiling::log(Level::Warn, &message);
                return self.next(now);
            }
        };
        pass.refused = 0;
        pass.bytes += read;
        self.due = now.saturating_add(self.pace.time(read));
    }

    /// Go on with the next partition.
    fn next(&mut self, now: Duration) {
        if let Some(pass) = &mut self.pass {
            pass.left.pop();
            pass.begun = false;
            pass.refused = 0;
        }
        self.due = now.saturating_add(NEXT);
    }
}

impl Pass {
    const fn new(began: Duration, left: Vec<GroupId>) -> Self {
        Self {
            began,
            left,
            begun: false,
            refused: 0,
            segments: 0,
            bytes: 0,
            damaged: 0,
        }
    }

    fn report(&self) {
        let (segments, mib) = (self.segments, self.bytes >> 20);
        let (level, found) = match self.damaged {
            0 => (Level::Info, "all intact".into()),
            damaged => (Level::Error, format!("{damaged} damaged")),
        };
        let message = format!("storage check: read {segments} segments, {mib} MiB, {found}");
        profiling::log(level, &message);
    }
}

fn damaged(stored: &Stored<'_>, segment: u64, damage: &str) -> String {
    let remedy = if stored.only_copy {
        "It is the only copy, and this broker does not start again with it: read the records out \
         into another topic before you stop it"
    } else {
        "This copy goes on, but the broker does not start again with it. Take the segment from \
         the other two brokers while they have it: GETTING_STARTED.md says how, under \
         \"Recover a partition\""
    };
    let partition = stored.name;
    format!("partition {partition}: segment {segment} is not what was written: {damage}. {remedy}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_shards_of_a_device_share_its_rate() {
        let check = ozzy_config::StorageCheck {
            interval_secs: 60,
            bytes_per_second: 1024,
        };
        let time = |shards, bytes| StorageCheckPace::new(check, shards).time(bytes);
        assert_eq!(time(1, 512), Duration::from_millis(500));
        assert_eq!(time(4, 512), Duration::from_secs(2));
        // Never a pause without an end, however low the rate.
        assert_eq!(time(4096, 1), Duration::from_secs(1));
    }
}
