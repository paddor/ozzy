//! Recent diagnostics of a Logs reply.

use super::fields::{count, list, read_text, text};
use crate::{data::CodecError, layout::Reader};

/// A diagnostic the broker process logged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    /// Milliseconds after the broker started; 0 for earlier entries.
    pub uptime_ms: u64,
    /// Severity.
    pub level: LogLevel,
    /// The logging thread's name.
    pub thread: String,
    /// The message.
    pub message: String,
}

/// Severity of a [`LogEntry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum LogLevel {
    /// A notable state transition.
    Info = 0,
    /// Recoverable pressure or degraded execution.
    Warn = 1,
    /// Execution failure.
    Error = 2,
}

pub(super) fn encode(out: &mut Vec<u8>, entries: &[LogEntry]) -> Result<(), CodecError> {
    count(out, entries.len())?;
    for entry in entries {
        out.extend_from_slice(&entry.uptime_ms.to_be_bytes());
        out.push(entry.level as u8);
        text(out, &entry.thread)?;
        text(out, &entry.message)?;
    }
    Ok(())
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Vec<LogEntry>, CodecError> {
    list(reader, |reader| {
        Ok(LogEntry {
            uptime_ms: reader.u64()?,
            level: match reader.u8()? {
                0 => LogLevel::Info,
                1 => LogLevel::Warn,
                2 => LogLevel::Error,
                _ => return Err(CodecError::Profile),
            },
            thread: read_text(reader)?,
            message: read_text(reader)?,
        })
    })
}
