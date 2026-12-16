//! Fair round-robin turns over ordered maps.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

/// First entry after `last`, wrapping to the first entry.
pub(crate) fn after<'a, K: Ord, V>(
    map: &'a BTreeMap<K, V>,
    last: Option<&K>,
) -> Option<(&'a K, &'a V)> {
    last.and_then(|last| map.range((Excluded(last), Unbounded)).next())
        .or_else(|| map.first_key_value())
}

/// A bounded pass over an ordered map: visits continue after the last one,
/// wrapping, until the pass has used its visits.
#[derive(Debug)]
pub(crate) struct Sweep<K> {
    last: Option<K>,
    remaining: usize,
}

impl<K: Ord + Copy> Sweep<K> {
    /// A pass of `visits` from the first entry.
    pub(crate) const fn new(visits: usize) -> Self {
        Self {
            last: None,
            remaining: visits,
        }
    }

    /// Give the pass `visits` more from where it stands.
    pub(crate) const fn restart(&mut self, visits: usize) {
        self.remaining = visits;
    }

    /// Visit at most `visits` more.
    pub(crate) fn limit(&mut self, visits: usize) {
        self.remaining = self.remaining.min(visits);
    }

    /// The entry after the last visit, if the pass has a visit left.
    pub(crate) fn next<'a, V>(&mut self, map: &'a BTreeMap<K, V>) -> Option<(&'a K, &'a V)> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        let (key, value) = after(map, self.last.as_ref())?;
        self.last = Some(*key);
        Some((key, value))
    }

    /// The last visit did not count.
    pub(crate) const fn refund(&mut self) {
        self.remaining += 1;
    }

    /// Whether the pass has used its visits.
    pub(crate) const fn done(&self) -> bool {
        self.remaining == 0
    }
}

/// Mutable form of [`after`].
pub(crate) fn after_mut<K: Ord + Copy, V>(
    map: &mut BTreeMap<K, V>,
    last: Option<K>,
) -> Option<(K, &mut V)> {
    // The greatest key decides the wrap without a key search, so only the
    // range walk compares keys.
    let lower = match last {
        Some(last)
            if map
                .last_key_value()
                .is_some_and(|(greatest, _)| *greatest > last) =>
        {
            Excluded(last)
        }
        _ => Unbounded,
    };
    map.range_mut((lower, Unbounded))
        .next()
        .map(|(&key, value)| (key, value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turns_advance_past_the_last_key_and_wrap_after_the_greatest() {
        let mut map = BTreeMap::from([(2, 'b'), (4, 'd'), (6, 'f')]);
        for (last, expected) in [
            (None, 2),
            (Some(1), 2),
            (Some(2), 4),
            (Some(5), 6),
            (Some(6), 2),
            (Some(9), 2),
        ] {
            assert_eq!(
                after(&map, last.as_ref()).map(|(&key, _)| key),
                Some(expected)
            );
            assert_eq!(
                after_mut(&mut map, last).map(|(key, _)| key),
                Some(expected)
            );
        }
        map.clear();
        assert!(after_mut(&mut map, Some(1)).is_none());
    }

    #[test]
    fn a_sweep_wraps_within_its_visits_and_resumes_where_it_stopped() {
        let map = BTreeMap::from([(2, 'b'), (4, 'd'), (6, 'f')]);
        let mut sweep = Sweep::new(4);
        let keys = |sweep: &mut Sweep<i32>| {
            std::iter::from_fn(|| sweep.next(&map).map(|(&key, _)| key)).collect::<Vec<_>>()
        };
        assert_eq!(keys(&mut sweep), [2, 4, 6, 2]);
        assert!(sweep.done());
        sweep.restart(usize::MAX);
        sweep.limit(map.len());
        sweep.refund();
        assert_eq!(keys(&mut sweep), [4, 6, 2, 4]);
    }
}
