//! Which cursor a reader poll visits next.

/// Most records one cursor returns in a row while others wait. A busy
/// partition then pays the visits of quiet ones once per run, not per record.
pub(super) const RUN_RECORDS: usize = 64;

/// Round-robin position over the reader's cursors, the visits left before
/// the reader may wait, and the records the current cursor returned in a row.
#[derive(Debug, Default)]
pub(super) struct Sweep {
    next: usize,
    remaining: usize,
    run: usize,
}

impl Sweep {
    /// The cursor set changed to `count` cursors: start a new sweep.
    pub(super) fn reset(&mut self, count: usize) {
        self.next = if count == 0 { 0 } else { self.next % count };
        self.remaining = 0;
        self.run = 0;
    }

    /// Visits this poll may make: a fresh sweep covers all `count` cursors,
    /// at most `limit` of them per poll.
    pub(super) fn visits(&mut self, count: usize, limit: usize) -> usize {
        if self.remaining == 0 {
            self.remaining = count;
        }
        self.remaining.min(limit)
    }

    /// The cursor to visit, stepping past it. A compare, not `%`: a division
    /// per record is measurable.
    pub(super) fn step(&mut self, count: usize) -> usize {
        let index = self.next;
        self.next = if index + 1 == count { 0 } else { index + 1 };
        self.remaining -= 1;
        index
    }

    /// Cursor `index` returned a record. It may hold more: stay on it for a
    /// bounded run. Every cursor is visited again before the reader waits.
    pub(super) fn delivered(&mut self, index: usize, count: usize) {
        self.run += 1;
        if self.run < RUN_RECORDS {
            self.next = index;
        } else {
            self.run = 0;
        }
        self.remaining = count;
    }

    /// The visited cursor was gated or had nothing to return.
    pub(super) fn passed(&mut self) {
        self.run = 0;
    }

    /// The sweep has cursors left to visit before the reader may wait.
    pub(super) fn unfinished(&self) -> bool {
        self.remaining > 0
    }
}

#[cfg(test)]
mod tests {
    use super::{RUN_RECORDS, Sweep};

    /// Poll like `TopicReader::poll` over cursors holding `held` records:
    /// the cursor that returned each record, and `None` where a poll found
    /// nothing in a finished sweep.
    fn deliver(held: &mut [usize], polls: usize) -> Vec<Option<usize>> {
        let mut sweep = Sweep::default();
        let count = held.len();
        let mut order = Vec::new();
        for _ in 0..polls * count {
            if order.len() == polls {
                break;
            }
            let mut found = None;
            for _ in 0..sweep.visits(count, 16) {
                let index = sweep.step(count);
                if held[index] == 0 {
                    sweep.passed();
                    continue;
                }
                held[index] -= 1;
                sweep.delivered(index, count);
                found = Some(index);
                break;
            }
            if found.is_none() && sweep.unfinished() {
                continue;
            }
            order.push(found);
        }
        order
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
            vec![
                (0, RUN_RECORDS),
                (2, RUN_RECORDS),
                (0, 100 - RUN_RECORDS),
                (2, 100 - RUN_RECORDS),
            ]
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
        assert_eq!(sweep.visits(5, 16), 5);
        for _ in 0..4 {
            sweep.step(5);
        }
        // A detach left three cursors; the sweep starts over at 4 % 3.
        sweep.reset(3);
        assert!(!sweep.unfinished());
        assert_eq!(sweep.visits(3, 16), 3);
        assert_eq!(sweep.step(3), 1);
    }
}
