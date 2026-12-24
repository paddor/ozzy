//! How long appends take to confirm.

use super::Command;
use crate::profiling::{Event, count, event};
use std::time::Instant;

/// Times one append of a partition at a time, so that many appends in flight
/// do not each read the clock.
#[derive(Debug, Default)]
pub(super) struct Timing {
    running: bool,
}

impl Timing {
    /// A request of kind `command` was admitted. Returns its start if it is the
    /// one to time.
    pub(super) fn start(&mut self, command: Command) -> Option<Instant> {
        if self.running || !matches!(command, Command::Append(_)) {
            return None;
        }
        self.running = true;
        Some(Instant::now())
    }

    /// The request with this `start` ended, confirmed or not.
    pub(super) fn finish(&mut self, start: Option<Instant>, confirmed: bool) {
        let Some(start) = start else {
            return;
        };
        self.running = false;
        if confirmed {
            let micros = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
            count(Event::AppendConfirmMicros, micros);
            event(Event::AppendTimed);
        }
    }
}
