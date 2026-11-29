//! One adaptive encoder per partition session. Only attempted Zstd frames
//! enter its window. The next frame uses the level chosen by the last window.

use super::level_walk::LevelWalk;
use omq_tokio::proto::transform::{ADAPT_WINDOW, OutputWindow};
use std::ops::Range;
use std::time::{Duration, Instant};
use zrip::adaptive::{CompressStats, MIN_WINDOW_BYTES};

pub(in crate::replicated::writer) struct Feedback {
    walk: LevelWalk,
    started: Option<Instant>,
    stats: CompressStats,
    output: OutputWindow,
}

impl Feedback {
    pub(super) fn new() -> Self {
        Self {
            walk: LevelWalk::new(),
            started: None,
            stats: CompressStats::default(),
            output: OutputWindow::default(),
        }
    }

    pub(super) fn level(&self) -> i32 {
        self.walk.level()
    }

    pub(in crate::replicated::writer) fn blocked(&mut self, duration: Duration) {
        if self.started.is_some() {
            self.output.blocked += duration;
        }
    }

    pub(super) fn record(
        &mut self,
        plain: usize,
        stored: usize,
        encode: Range<Instant>,
        backlogged: bool,
    ) -> i32 {
        let Range { start: begin, end } = encode;
        let started = *self.started.get_or_insert(begin);
        self.stats.record(plain, stored, end - begin);
        self.output.batches = self.output.batches.saturating_add(1);
        if backlogged {
            self.output.overflowed = self.output.overflowed.saturating_add(1);
        }
        let elapsed = end - started;
        if elapsed >= ADAPT_WINDOW && self.stats.plain >= MIN_WINDOW_BYTES {
            self.output.elapsed = elapsed;
            self.walk.update(
                std::mem::take(&mut self.stats),
                std::mem::take(&mut self.output),
            );
            self.started = Some(end);
        }
        self.level()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_zstd_waits_for_enough_input_and_time_then_responds_to_pressure() {
        let begin = Instant::now();
        let ms = Duration::from_millis(1);
        for (backlog, blocked_ms, want) in
            [(true, 0, -2), (true, 9, 1), (false, 0, 1), (true, 3, -1)]
        {
            let mut feedback = Feedback::new();
            let half = MIN_WINDOW_BYTES as usize / 2;
            assert_eq!(
                feedback.record(half, half / 2, begin..begin + ms, backlog),
                -1
            );
            feedback.blocked(ms * blocked_ms);
            let end = begin + ADAPT_WINDOW;
            assert_eq!(
                feedback.record(half - 1, half / 2, end..end + ms, backlog),
                -1
            );
            assert_eq!(feedback.record(1, 1, end + ms..end + ms * 2, backlog), want);
        }
        let mut feedback = Feedback::new();
        assert_eq!(
            feedback.record(MIN_WINDOW_BYTES as usize, 100, begin..begin + ms, true),
            -1
        );
    }

    #[test]
    fn adaptive_zstd_reverts_a_denser_level_when_the_sender_slows_down() {
        let mut feedback = Feedback::new();
        let begin = Instant::now();
        let bytes = MIN_WINDOW_BYTES as usize;
        assert_eq!(
            feedback.record(2 * bytes, bytes, begin..begin + ADAPT_WINDOW, false),
            1
        );
        assert_eq!(
            feedback.record(
                bytes,
                bytes / 3,
                begin + ADAPT_WINDOW..begin + 2 * ADAPT_WINDOW,
                false
            ),
            -1
        );
    }
}
