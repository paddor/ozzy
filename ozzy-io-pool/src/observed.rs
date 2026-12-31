//! What telemetry learns about one physical job: how often, how much, and how
//! long.

use ozzy_io::{Class, Operation, Outcome};
use ozzy_telemetry::{Event, Level, Stage};
use std::{
    io,
    time::{Duration, Instant},
};

/// A read, write, or sync that takes this long stalls the partitions that wait
/// for it.
const SLOW: Duration = Duration::from_millis(100);

/// One job from its queue to its result. The worker that executes it counts.
pub(super) struct Observed {
    /// Only while stage diagnostics are enabled.
    queued: Option<Instant>,
    started: Option<Instant>,
    /// Names the operation, and tells probe misses apart.
    operation: &'static str,
}

impl Observed {
    /// A job on its way to a worker.
    pub(super) fn queued() -> Self {
        Self {
            queued: ozzy_telemetry::start(),
            started: None,
            operation: "unstarted",
        }
    }

    /// Execution starts. Counters and the time always; stage timing only when
    /// this thread enabled stage diagnostics.
    pub(super) fn start(&mut self, class: Class, operation: &Operation) {
        ozzy_telemetry::finish(Stage::IoQueue, self.queued.take());
        self.started = Some(Instant::now());
        ozzy_telemetry::event(Event::IoStarted);
        if class == Class::Progress {
            ozzy_telemetry::event(Event::IoProgressStarted);
        }
        self.operation = match operation.unprotected() {
            Operation::Open { .. } | Operation::OpenDirectory { .. } => "open",
            Operation::Metadata { .. } => "metadata",
            Operation::Read { .. } | Operation::ReadStored { .. } => "read",
            Operation::Write { .. } => "write",
            // Its barrier takes nearly all of its time.
            Operation::Sync { .. } | Operation::WriteSynced { .. } => "sync",
            Operation::CreateFile { .. } => "create",
            Operation::WriteBehind { .. } => "write_behind",
            Operation::RemoveFile { .. } | Operation::RemoveDirectory { .. } => "remove",
            Operation::CreateDirectory { .. } => "create_directory",
            Operation::ReadDirectory { .. } | Operation::ReadDirectoryPage { .. } => "list",
            Operation::Rename { .. } => "rename",
            Operation::HardLink { .. } => "link",
            Operation::SetLength { .. } | Operation::Allocate { .. } | Operation::Extend { .. } => {
                "allocate"
            }
            Operation::LockExclusive { .. } => "lock",
            Operation::FreeSpace { .. } => "free_space",
            _ => "other",
        };
    }

    /// Execution ended with `result`.
    pub(super) fn finish(&mut self, result: &io::Result<Outcome>) {
        if let Some(started) = self.started.take() {
            self.took(started.elapsed());
            if ozzy_telemetry::enabled() {
                ozzy_telemetry::finish(Stage::IoExecution, Some(started));
            }
        }
        match result {
            Ok(outcome) => {
                ozzy_telemetry::event(Event::IoCompleted);
                match outcome {
                    Outcome::Written(bytes) => {
                        ozzy_telemetry::count(Event::IoWriteBytes, *bytes as u64);
                    }
                    Outcome::Read(bytes) => {
                        ozzy_telemetry::count(Event::IoReadBytes, bytes.as_slice().len() as u64);
                    }
                    _ => {}
                }
            }
            Err(error) => self.failed(error.kind()),
        }
    }

    /// Count an operation that partitions wait for, and its time. Both when it
    /// ends, so that their quotient is the average.
    fn took(&self, elapsed: Duration) {
        let (event, time) = match self.operation {
            "read" => (Event::IoRead, Event::IoReadMicros),
            "write" => (Event::IoWrite, Event::IoWriteMicros),
            "sync" | "create" => (Event::IoSync, Event::IoSyncMicros),
            _ => return,
        };
        ozzy_telemetry::event(event);
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        ozzy_telemetry::count(time, micros);
        if elapsed >= SLOW {
            ozzy_telemetry::event(Event::IoSlow);
        }
    }

    fn failed(&self, kind: io::ErrorKind) {
        let probe = matches!(kind, io::ErrorKind::NotFound | io::ErrorKind::AlreadyExists)
            && matches!(
                self.operation,
                "open" | "create" | "metadata" | "remove" | "rename" | "create_directory" | "list"
            );
        let (event, level) = if probe {
            (Event::IoProbeMissed, Level::Info)
        } else {
            (Event::IoFailed, Level::Error)
        };
        ozzy_telemetry::event(event);
        // Probe misses are expected; they would crowd the recent log.
        if !probe || ozzy_telemetry::enabled() {
            let failed = format!("storage {} returned {kind:?}", self.operation);
            ozzy_telemetry::log(level, &failed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counted(event: Event) -> u64 {
        ozzy_telemetry::totals().get(event)
    }

    /// Other tests of this process do I/O too, so the totals may grow by more.
    #[test]
    fn reads_writes_and_syncs_count_their_time_and_slow_ones() {
        for (operation, event, time) in [
            ("read", Event::IoRead, Event::IoReadMicros),
            ("write", Event::IoWrite, Event::IoWriteMicros),
            ("sync", Event::IoSync, Event::IoSyncMicros),
        ] {
            let job = Observed {
                operation,
                ..Observed::queued()
            };
            let (before, slow) = (counted(time), counted(Event::IoSlow));
            let jobs = counted(event);
            job.took(Duration::from_millis(250));
            assert!(counted(time) >= before + 250_000, "{operation}");
            assert!(counted(event) > jobs, "{operation}");
            assert!(counted(Event::IoSlow) > slow, "{operation}");
        }
    }

    /// A journal moves its spare segment file without asking whether it has
    /// one. An operator has nothing to repair then.
    #[test]
    fn a_missing_path_is_no_error_but_a_missing_handle_is() {
        for (operation, event) in [
            ("open", Event::IoProbeMissed),
            ("rename", Event::IoProbeMissed),
            ("write", Event::IoFailed),
        ] {
            let mut job = Observed {
                operation,
                ..Observed::queued()
            };
            let before = counted(event);
            job.finish(&Err(io::ErrorKind::NotFound.into()));
            assert!(counted(event) > before, "{operation}");
        }
    }
}
