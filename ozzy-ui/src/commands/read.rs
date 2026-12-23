//! Records of one partition.

use super::{brokers::Brokers, print, print::Listing};
use crate::{
    reading::NO_CONFIG,
    records::{Span, Start},
    units,
};
use std::time::{SystemTime, UNIX_EPOCH};

/// Which records to show. The newest, unless told where to start.
#[derive(Clone, Debug, clap::Args)]
pub struct Read {
    /// Topic and partition number, as in `orders/0`.
    partition: String,
    /// Start at this offset, or at the first one retention left.
    #[arg(long, value_name = "OFFSET")]
    from: Option<u64>,
    /// Start at the first record of this long ago, for example `2h`.
    #[arg(long, value_name = "AGE", value_parser = units::age, conflicts_with = "from")]
    since: Option<u64>,
    /// Records to show at most.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..=10_000))]
    count: u32,
}

impl Read {
    pub(super) async fn run(self, brokers: &Brokers) -> Result<Listing, String> {
        let reader = brokers.reader().ok_or(NO_CONFIG)?;
        let cluster = brokers.observe(&[]).await?;
        let rows = cluster.partitions();
        let known = rows.iter().any(|row| row.label() == self.partition);
        let from = match (self.from, self.since) {
            (Some(offset), _) => Start::Offset(offset),
            (None, Some(age)) => Start::Since(ago(age)),
            (None, None) => Start::Newest,
        };
        let span = Span::of(&self.partition, from, self.count as usize);
        let span = span.filter(|_| known);
        let span =
            span.ok_or_else(|| format!("no partition {}, as in orders/0", self.partition))?;
        let page = reader.read(cluster.brokers(), &span).await?;
        Ok(print::records(&page.records))
    }
}

/// The Unix time in milliseconds of `seconds` ago.
pub(super) fn ago(seconds: u64) -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.map_or(0, |now| now.as_secs());
    now.saturating_sub(seconds).saturating_mul(1000)
}
