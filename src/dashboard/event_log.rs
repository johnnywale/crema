//! Recent warnings and errors, shown on the dashboard.

use parking_lot::Mutex;
use serde::Serialize;
use std::collections::VecDeque;
use std::time::{SystemTime, UNIX_EPOCH};

/// A log message.
#[derive(Debug, Clone, Serialize)]
pub struct LogEntry {
    /// Number of the message, counted from 1.
    pub seq: u64,
    /// Time in milliseconds since the Unix epoch.
    pub timestamp_ms: u64,
    /// Log level, for example `WARN`.
    pub level: String,
    /// Module that logged the message.
    pub target: String,
    /// The message and its fields.
    pub message: String,
}

/// Keeps the most recent log messages in memory.
///
/// The application fills it, usually from a `tracing` layer (see the
/// `dashboard-demo` example), and passes it to `DashboardConfig::with_event_log`.
/// It covers the whole process, not a single node.
#[derive(Debug)]
pub struct EventLog {
    capacity: usize,
    /// The messages, oldest first, and the number of the last one.
    entries: Mutex<(VecDeque<LogEntry>, u64)>,
}

impl EventLog {
    /// Create a log that keeps the last `capacity` messages.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            entries: Mutex::new((VecDeque::new(), 0)),
        }
    }

    /// Add a message. Drops the oldest one if the log is full.
    pub fn push(
        &self,
        level: impl Into<String>,
        target: impl Into<String>,
        message: impl Into<String>,
    ) {
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut guard = self.entries.lock();
        let (entries, last_seq) = &mut *guard;
        *last_seq += 1;
        if entries.len() == self.capacity {
            entries.pop_front();
        }
        entries.push_back(LogEntry {
            seq: *last_seq,
            timestamp_ms,
            level: level.into(),
            target: target.into(),
            message: message.into(),
        });
    }

    /// Get the messages, newest first, and how many were logged in total.
    pub fn recent(&self) -> (Vec<LogEntry>, u64) {
        let guard = self.entries.lock();
        (guard.0.iter().rev().cloned().collect(), guard.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_keeps_the_newest_messages() {
        let log = EventLog::new(2);
        for message in ["a", "b", "c"] {
            log.push("WARN", "test", message);
        }

        let (entries, total) = log.recent();
        let messages: Vec<_> = entries.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(messages, ["c", "b"]);
        assert_eq!(entries[0].seq, 3);
        assert_eq!(total, 3);
    }
}
