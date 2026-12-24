//! The process's recent diagnostics, for consoles. Logging is rare, so one
//! lock costs little; the newest entries replace the oldest.

use crate::Level;
use std::{
    collections::VecDeque,
    sync::{Condvar, Mutex, MutexGuard, PoisonError},
    time::Instant,
};

/// Entries kept across all threads.
const ENTRIES: usize = 64;

static RECENT: Mutex<VecDeque<LogEntry>> = Mutex::new(VecDeque::new());
static LOGGED: Condvar = Condvar::new();

/// One recent diagnostic.
#[derive(Clone, Debug)]
pub struct LogEntry {
    /// Its number in this process, counted from 1 without gaps.
    pub sequence: u64,
    /// When it was logged.
    pub at: Instant,
    /// Its severity.
    pub level: Level,
    /// The logging thread's name, or its ID when unnamed.
    pub thread: String,
    /// At most 256 UTF-8 bytes.
    pub message: String,
}

pub(crate) fn keep(level: Level, message: &str) {
    let thread = std::thread::current();
    let mut entry = LogEntry {
        sequence: 1,
        at: Instant::now(),
        level,
        thread: thread
            .name()
            .map_or_else(|| format!("{:?}", thread.id()), str::to_owned),
        message: message.to_owned(),
    };
    let mut recent = lock();
    entry.sequence += last(&recent);
    if recent.len() == ENTRIES {
        recent.pop_front();
    }
    recent.push_back(entry);
    drop(recent);
    LOGGED.notify_all();
}

fn lock() -> MutexGuard<'static, VecDeque<LogEntry>> {
    RECENT.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The number of the newest diagnostic, 0 before the first.
fn last(recent: &VecDeque<LogEntry>) -> u64 {
    recent.back().map_or(0, |entry| entry.sequence)
}

/// The latest 64 diagnostics of every thread, oldest first, whether or not
/// telemetry publishes them.
pub fn recent_logs() -> Vec<LogEntry> {
    lock().iter().cloned().collect()
}

/// Block this thread until there is a diagnostic newer than number `sequence`.
/// [`recent_logs`] has it then, unless 64 more followed.
pub fn wait_for_log(sequence: u64) {
    let nothing_new = |recent: &mut VecDeque<LogEntry>| last(recent) <= sequence;
    drop(LOGGED.wait_while(lock(), nothing_new));
}
