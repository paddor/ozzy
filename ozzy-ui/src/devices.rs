//! How full each device of a broker is, and how much more its partitions
//! may take.

use crate::{facts::Facts, health::Severity};
use ozzy_proto::admin::{DeviceRow, Space};
use std::{collections::BTreeSet, num::NonZeroU64};

/// Less free space than this share of the device, or than this many bytes on
/// a large one, is little.
const LITTLE: (f64, u64) = (0.10, 64 << 30);
/// The same for next to nothing.
const NOTHING: (f64, u64) = (0.03, 16 << 30);

/// One device and the partitions on it.
#[derive(Debug)]
pub(crate) struct Device<'a> {
    pub(crate) row: &'a DeviceRow,
    /// Bytes its partitions take.
    pub(crate) stored: u64,
    /// Bytes its partitions may still grow by until their retention holds
    /// them, as far as it does.
    pub(crate) growth: u64,
}

impl<'a> Device<'a> {
    pub(crate) fn all(facts: &'a Facts) -> Vec<Self> {
        let devices = facts.devices.iter();
        devices.map(|row| Self::new(facts, row)).collect()
    }

    fn new(facts: &'a Facts, row: &'a DeviceRow) -> Self {
        let partitions = facts.broker.iter().flat_map(|broker| &broker.partitions);
        let here = partitions.filter(|partition| row.shards.contains(&partition.shard));
        let here: BTreeSet<_> = here.map(|partition| partition.group).collect();
        let statuses = facts.statuses();
        let statuses = statuses.filter(|status| here.contains(&status.group));
        let (mut stored, mut growth) = (0, 0);
        for log in statuses.filter_map(|status| status.log.as_ref()) {
            let limit = log.retention_bytes.map_or(0, NonZeroU64::get);
            stored += log.segment_bytes;
            growth += limit.saturating_sub(log.segment_bytes);
        }
        Self {
            row,
            stored,
            growth,
        }
    }

    /// The share of the device that is free.
    pub(crate) fn free(&self) -> Option<f64> {
        let space = self.row.space?;
        (space.total > 0).then_some(space.available as f64 / space.total as f64)
    }

    /// How bad it is that no more is free.
    pub(crate) fn severity(&self) -> Option<Severity> {
        let space = self.row.space?;
        if short(space, NOTHING) {
            Some(Severity::Critical)
        } else {
            short(space, LITTLE).then_some(Severity::Warning)
        }
    }
}

fn short(space: Space, (share, bytes): (f64, u64)) -> bool {
    let limit = (space.total as f64 * share).min(bytes as f64);
    (space.available as f64) < limit
}
