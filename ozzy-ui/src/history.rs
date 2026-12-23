//! The last minutes of a broker's key rates, for the graphs.

use std::collections::VecDeque;

/// Samples kept: five minutes at the default interval.
const SAMPLES: usize = 300;

/// Values in the order they were taken.
#[derive(Debug, Default)]
pub(crate) struct Series(VecDeque<f64>);

impl Series {
    pub(crate) fn push(&mut self, value: f64) {
        if self.0.len() == SAMPLES {
            self.0.pop_front();
        }
        self.0.push_back(value);
    }

    /// Add the values of `other` to these, the latest to the latest.
    pub(crate) fn add(&mut self, other: &Self) {
        while self.0.len() < other.0.len() {
            self.0.push_front(0.0);
        }
        for (sum, value) in self.0.iter_mut().rev().zip(other.0.iter().rev()) {
            *sum += value;
        }
    }

    pub(crate) fn latest(&self) -> Option<f64> {
        self.0.back().copied()
    }

    /// The last `count` values, the oldest first.
    pub(crate) fn tail(&self, count: usize) -> impl Iterator<Item = f64> + '_ {
        let skipped = self.0.len().saturating_sub(count);
        self.0.iter().skip(skipped).copied()
    }
}

/// One broker's rates, a sample per refresh.
#[derive(Debug, Default)]
pub(crate) struct History {
    /// Records per second on the partitions it leads.
    pub(crate) records: Series,
    /// Bytes per second its journals write.
    pub(crate) written: Series,
    /// Bytes per second it reads from its devices.
    pub(crate) read: Series,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn series(values: impl IntoIterator<Item = f64>) -> Series {
        let mut series = Series::default();
        for value in values {
            series.push(value);
        }
        series
    }

    #[test]
    fn a_series_keeps_the_latest_values() {
        let series = series((0..=SAMPLES as u32).map(f64::from));
        assert_eq!(series.tail(SAMPLES * 2).count(), SAMPLES);
        assert_eq!(series.tail(2).collect::<Vec<_>>(), [299.0, 300.0]);
        assert_eq!(series.latest(), Some(300.0));
        assert_eq!(Series::default().latest(), None);
    }

    #[test]
    fn sums_line_up_the_latest_values() {
        let mut sum = series([1.0, 2.0]);
        sum.add(&series([10.0, 20.0, 30.0]));
        assert_eq!(sum.tail(9).collect::<Vec<_>>(), [10.0, 21.0, 32.0]);
        sum.add(&series([100.0]));
        assert_eq!(sum.tail(9).collect::<Vec<_>>(), [10.0, 21.0, 132.0]);
    }
}
