//! What this process logs, on stderr. One thread writes it, so a reader that
//! does not keep up delays no owner that logs.

use ozzy_proto::utc;
use ozzy_runtime::profiling::{Level, LogEntry, recent_logs, wait_for_log};
use std::{
    io::Write,
    sync::{Mutex, PoisonError},
    time::{Duration, SystemTime},
};

/// The number of the last message written.
static WRITTEN: Mutex<u64> = Mutex::new(0);

/// Write every message from now on. [`flush`] writes the last ones before the
/// process ends.
pub(super) fn start() -> std::io::Result<()> {
    let write = || {
        loop {
            let written = *WRITTEN.lock().unwrap_or_else(PoisonError::into_inner);
            wait_for_log(written);
            flush();
        }
    };
    let thread = std::thread::Builder::new().name("ozzy/log".into());
    thread.spawn(write).map(drop)
}

/// Write the messages that nobody wrote yet.
pub(super) fn flush() {
    let mut written = WRITTEN.lock().unwrap_or_else(PoisonError::into_inner);
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let now = now.unwrap_or_default();
    let mut stderr = std::io::stderr().lock();
    for entry in recent_logs() {
        let Some(missed) = entry.sequence.checked_sub(*written + 1) else {
            continue;
        };
        // Without a reader of stderr there is nobody to tell.
        if missed > 0 {
            let _ = writeln!(stderr, "{missed} messages came too fast to write them here");
        }
        let _ = writeln!(stderr, "{}", line(&entry, now));
        *written = entry.sequence;
    }
}

/// `entry` as one line. `now` is the time since the Unix epoch.
fn line(entry: &LogEntry, now: Duration) -> String {
    let at = now.saturating_sub(entry.at.elapsed()).as_millis();
    let at = u64::try_from(at).unwrap_or(u64::MAX);
    let level = match entry.level {
        Level::Info => "INFO ",
        Level::Warn => "WARN ",
        Level::Error => "ERROR",
    };
    // A message may quote what a client sent.
    let mut message = String::with_capacity(entry.message.len());
    for letter in entry.message.chars() {
        if letter.is_control() {
            message.extend(letter.escape_default());
        } else {
            message.push(letter);
        }
    }
    let (time, ms, thread) = (utc(at), at % 1000, &entry.thread);
    format!("{time}.{ms:03}Z {level} {thread}: {message}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn a_message_is_one_line_with_its_time() {
        let entry = LogEntry {
            sequence: 1,
            at: Instant::now(),
            level: Level::Warn,
            thread: "ozzy/shard/1".into(),
            message: "client \"a\nb\" \u{1b}[31mis over".into(),
        };
        let now = Duration::from_millis(1_798_074_062_500);
        let line = line(&entry, now);
        // The test may run for some milliseconds before it asks.
        let (time, message) = line.split_once(' ').unwrap();
        assert_eq!(time, "2026-12-24");
        let (_, message) = message.split_once(' ').unwrap();
        assert_eq!(
            message,
            r#"WARN  ozzy/shard/1: client "a\nb" \u{1b}[31mis over"#
        );
    }
}
