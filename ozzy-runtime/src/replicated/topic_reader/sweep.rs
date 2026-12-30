//! Which cursor a reader poll visits next.

/// Most records and frames taken from one cursor in a row while others wait.
/// A busy partition then pays the visits of quiet ones once per run, not per
/// record.
pub(super) const RUN: usize = 64;

/// Round-robin position over the reader's cursors, and how often the reader
/// took something from the current one in a row.
#[derive(Debug, Default)]
pub(super) struct Sweep {
    next: usize,
    run: usize,
}

impl Sweep {
    /// The cursor set changed to `count` cursors.
    pub(super) fn reset(&mut self, count: usize) {
        self.next = if count == 0 { 0 } else { self.next % count };
        self.run = 0;
    }

    /// The cursor to visit, stepping past it. A compare, not `%`: a division
    /// per record is measurable.
    pub(super) fn step(&mut self, count: usize) -> usize {
        let index = self.next;
        self.next = if index + 1 == count { 0 } else { index + 1 };
        index
    }

    /// Cursor `index` returned a record or staged a frame. It may hold more:
    /// stay on it for a bounded run.
    pub(super) fn took(&mut self, index: usize) {
        self.run += 1;
        if self.run < RUN {
            self.next = index;
        } else {
            self.run = 0;
        }
    }

    /// The visited cursor was gated or had nothing to take.
    pub(super) fn passed(&mut self) {
        self.run = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::{RUN, Sweep};

    /// Poll like `TopicReader::poll` over cursors holding `held` records:
    /// the cursor that returned each record, and `None` where a poll found
    /// nothing in all of them.
    fn deliver(held: &mut [usize], polls: usize) -> Vec<Option<usize>> {
        let mut sweep = Sweep::default();
        let count = held.len();
        let mut poll = || {
            for _ in 0..count {
                let index = sweep.step(count);
                if held[index] == 0 {
                    sweep.passed();
                    continue;
                }
                held[index] -= 1;
                sweep.took(index);
                return Some(index);
            }
            None
        };
        (0..polls).map(|_| poll()).collect()
    }

    #[test]
    fn busy_cursors_take_bounded_runs_in_turn() {
        let mut held = [100, 0, 100];
        let order = deliver(&mut held, 201);
        let runs: Vec<(usize, usize)> = order[..200]
            .chunk_by(|a, b| a == b)
            .map(|run| (run[0].unwrap(), run.len()))
            .collect();
        assert_eq!(
            runs,
            vec![(0, RUN), (2, RUN), (0, 100 - RUN), (2, 100 - RUN)]
        );
        // Every record went out before the reader found nothing.
        assert_eq!(order[200], None);
    }

    #[test]
    fn a_lone_busy_cursor_keeps_delivering_after_each_run() {
        let mut held = [0, 0, 150, 0];
        let order = deliver(&mut held, 151);
        assert!(order[..150].iter().all(|index| *index == Some(2)));
        assert_eq!(order[150], None);
    }

    #[test]
    fn reset_keeps_the_position_inside_the_new_cursor_set() {
        let mut sweep = Sweep::default();
        for _ in 0..4 {
            sweep.step(5);
        }
        // A detach left three cursors; the reader goes on at 4 % 3.
        sweep.reset(3);
        assert_eq!(sweep.step(3), 1);
    }
}
