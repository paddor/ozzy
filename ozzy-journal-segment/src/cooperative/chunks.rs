use super::{Budget, TURN_ROWS};
use std::cmp::Ordering;

/// Sort `values` in chunks of one turn's rows, yielding between chunks, and
/// return them in merged order. A chunk sort is a plain unstable sort, which
/// finishes nearly ordered rows in about one pass. Cancellation leaves a
/// permutation; the merge allocates one entry per chunk.
pub(crate) async fn sort_chunks<T>(
    values: &mut [T],
    compare: fn(&T, &T) -> Ordering,
) -> Merged<'_, T> {
    let mut budget = Budget::default();
    for chunk in values.chunks_mut(TURN_ROWS) {
        chunk.sort_unstable_by(compare);
        budget.spend(size_of_val(chunk), chunk.len()).await;
    }
    Merged::new(values, compare)
}

/// Sorted chunks of one slice, read in merged order.
pub(crate) struct Merged<'a, T> {
    values: &'a [T],
    compare: fn(&T, &T) -> Ordering,
    /// Each unfinished chunk's next row and end, a min-heap by next row.
    heap: Vec<(usize, usize)>,
}

impl<'a, T> Merged<'a, T> {
    fn new(values: &'a [T], compare: fn(&T, &T) -> Ordering) -> Self {
        let heap = (0..values.len())
            .step_by(TURN_ROWS)
            .map(|start| (start, values.len().min(start + TURN_ROWS)))
            .collect::<Vec<_>>();
        let mut merged = Self {
            values,
            compare,
            heap,
        };
        for root in (0..merged.heap.len() / 2).rev() {
            merged.sift_down(root);
        }
        merged
    }

    fn sift_down(&mut self, root: usize) {
        let (values, compare) = (self.values, self.compare);
        sift_down(&mut self.heap, root, |left, right| {
            compare(&values[left.0], &values[right.0]) == Ordering::Less
        });
    }
}

/// Restore min-heap order below `root`, where `less` orders two entries.
pub(crate) fn sift_down<T>(heap: &mut [T], mut root: usize, less: impl Fn(&T, &T) -> bool) {
    loop {
        let left = 2 * root + 1;
        let Some(first) = heap.get(left) else {
            return;
        };
        let child = match heap.get(left + 1) {
            Some(right) if less(right, first) => left + 1,
            _ => left,
        };
        if !less(&heap[child], &heap[root]) {
            return;
        }
        heap.swap(root, child);
        root = child;
    }
}

impl<'a, T> Iterator for Merged<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<&'a T> {
        let (next, end) = self.heap.first_mut()?;
        let value = &self.values[*next];
        *next += 1;
        if *next == *end {
            self.heap.swap_remove(0);
        }
        self.sift_down(0);
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_io::Scheduling;
    use std::{sync::Arc, task::Poll};

    fn sorted(values: &mut [usize]) -> (Vec<usize>, usize) {
        let scheduling = Arc::new(Scheduling::default());
        let mut sorting = std::pin::pin!(sort_chunks(values, usize::cmp));
        let mut polls = 0;
        loop {
            match scheduling.poll(sorting.as_mut()) {
                Poll::Ready(merged) => return (merged.copied().collect(), polls),
                Poll::Pending => {
                    assert!(scheduling.woken());
                    polls += 1;
                    assert!(polls < 10_000);
                }
            }
        }
    }

    #[test]
    fn chunk_sorting_merges_every_row_in_order_and_yields_between_chunks() {
        let counts = [
            0,
            1,
            2,
            TURN_ROWS - 1,
            TURN_ROWS,
            TURN_ROWS + 1,
            5000,
            1 << 16,
        ];
        for count in counts {
            for mut input in [
                (0..count).collect::<Vec<_>>(),
                (0..count).rev().collect(),
                (0..count).map(|index| (index * 7919) % 31).collect(),
            ] {
                let mut expected = input.clone();
                expected.sort_unstable();
                let (merged, polls) = sorted(&mut input);
                assert_eq!(merged, expected);
                assert_eq!(polls, count / TURN_ROWS);
            }
        }
    }

    #[test]
    fn cancelled_chunk_sorting_leaves_a_permutation() {
        let original: Vec<_> = (0..1 << 16).rev().collect();
        for cut in [1, 2, 10, 50] {
            let mut values = original.clone();
            let scheduling = Arc::new(Scheduling::default());
            let mut sorting = Box::pin(sort_chunks(&mut values, usize::cmp));
            for _ in 0..cut {
                assert!(scheduling.poll(sorting.as_mut()).is_pending());
            }
            drop(sorting);
            let mut observed = values.clone();
            observed.sort_unstable();
            assert_eq!(observed, (0..1 << 16).collect::<Vec<_>>());
            let (merged, _) = sorted(&mut values);
            assert_eq!(merged, observed);
        }
    }
}
