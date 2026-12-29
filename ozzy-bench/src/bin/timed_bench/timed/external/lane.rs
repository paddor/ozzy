//! One external writer lane: pacing, record generation, counters, and
//! confirmed offsets. The Iggy and Kafka send loops drive it and own every
//! clock read, so that both choose where measured time starts and ends.
use super::super::pacing::{Arrivals, Plan};
use super::{Config, Counts, Result, Value, Window, config, producer};
use bytes::Bytes;
use ozzy_proto::{GroupId, MessageId};
use serde_json::json;

pub(super) struct Lane<'a> {
    config: &'a Config,
    index: usize,
    window: Window,
    group: GroupId,
    arrivals: Option<Arrivals>,
    counts: Counts,
    partition: usize,
    /// Whether other lanes write to the same partition.
    shared: bool,
    /// The first confirmed offset, and the one after the last.
    first: Option<u64>,
    end: u64,
    /// The next record to submit.
    sequence: u64,
}

impl<'a> Lane<'a> {
    pub(super) fn new(config: &'a Config, index: usize, window: Window) -> Result<Self> {
        let plan = Plan::new(config, window, index)?;
        let mut counts = Counts::new(window);
        if let Some(plan) = &plan {
            counts.enable_schedule(plan.bounds());
        }
        let partition = index % config.partitions();
        Ok(Self {
            config,
            index,
            window,
            group: config::group(&config.args)?,
            arrivals: plan.as_ref().map(Arrivals::new),
            counts,
            partition,
            shared: partition + config.partitions() < config.writers,
            first: None,
            end: 0,
            sequence: 0,
        })
    }

    pub(super) fn partition(&self) -> usize {
        self.partition
    }

    pub(super) fn sequence(&self) -> u64 {
        self.sequence
    }

    /// The arrival plan of a paced lane.
    pub(super) fn plan(&self) -> Option<&Plan> {
        self.arrivals.as_ref().map(Arrivals::plan)
    }

    /// Whether a paced lane submitted every arrival it may.
    pub(super) fn exhausted(&self) -> bool {
        self.arrivals
            .as_ref()
            .is_some_and(|arrivals| arrivals.exhausted(self.sequence))
    }

    /// Whether the lane submitted its last record: its arrival limit, or the
    /// window end for an unpaced lane.
    pub(super) fn finished(&self, now: u64) -> bool {
        self.exhausted() || self.arrivals.is_none() && now >= self.window.end
    }

    /// Whether an overloaded ramp just lowered the arrival limit. Unpaced
    /// lanes do not read the clock here.
    pub(super) fn lower_on_backlog(&mut self, now: impl FnOnce() -> u64) -> Result<bool> {
        match &mut self.arrivals {
            Some(arrivals) => arrivals.lower_on_backlog(&mut self.counts, self.sequence, now),
            None => Ok(false),
        }
    }

    /// Generate the next record, stamped with `start`, and count its bytes.
    pub(super) fn record(&mut self, start: u64) -> Result<(MessageId, Bytes)> {
        let payload = producer::payload(self.config, self.index, self.sequence, start)?;
        let id = config::message_id(self.group, self.index, self.sequence);
        self.counts.record_bytes(id, &payload);
        Ok((id, payload))
    }

    /// Count the record generated at `start` as submitted.
    pub(super) fn submitted(&mut self, start: u64) {
        self.counts.submission(start, 1);
        self.sequence += 1;
    }

    /// Accept the offsets `base..base + records` for the records from
    /// `sequence` on. Lanes that share a partition may leave gaps between
    /// each other's records; a lane alone in its partition may not.
    pub(super) fn confirm(&mut self, base: u64, sequence: u64, records: usize) -> Result<()> {
        if if self.shared {
            base < sequence || base < self.end
        } else {
            base != sequence
        } {
            return Err("external confirmation differs from the submitted records".into());
        }
        self.end = base
            .checked_add(records as u64)
            .ok_or("external confirmation range overflow")?;
        self.first.get_or_insert(base);
        Ok(())
    }

    /// Count a confirmed record that was submitted at `start`.
    pub(super) fn complete(&mut self, sequence: u64, start: u64, finished: u64) -> Result<()> {
        if let Some(arrivals) = &self.arrivals {
            let due = arrivals.plan().due(sequence)?;
            self.counts.scheduled_complete(due, start, finished)
        } else {
            self.counts.complete(start, finished, 1)
        }
    }

    /// The lane row, once every submitted record is confirmed.
    pub(super) fn report(&self) -> Result<Value> {
        if self.counts.total != self.sequence {
            return Err("external writer lacks confirmations".into());
        }
        let mut row = self.counts.report(self.index);
        row["partition"] = json!(self.partition);
        row["confirmed_partition_offset_range"] =
            json!(self.first.map(|first| [first, self.end - 1]));
        Ok(row)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn shared_partitions_allow_offset_gaps_and_reject_reordered_confirmations() {
        let config = Config::new(super::super::super::super::Args::parse_from([
            "bench",
            "--processes",
            "--network-ingress",
            "--streaming",
            "--duration",
            "1",
            "--window",
            "3",
            "--partitions",
            "2",
            "--external-system",
            "redpanda",
            "--external-policy",
            "buffered",
            "--external-endpoint",
            "127.0.0.1:19092",
            "--group",
            "00000000-0000-0000-0000-000000000001",
        ]))
        .unwrap();
        let window = Window {
            start: 0,
            measured: 0,
            end: 1_000_000_000,
        };
        // Lanes 0 and 2 share partition 0; lane 1 has partition 1 alone.
        let mut shared = Lane::new(&config, 0, window).unwrap();
        for (sequence, base) in [(0, 3), (1, 8)] {
            shared.record(100).unwrap();
            shared.submitted(100);
            shared.confirm(base, sequence, 1).unwrap();
            assert!(shared.report().is_err());
            shared.complete(sequence, 100, 200).unwrap();
        }
        assert!(shared.confirm(7, 2, 1).is_err());
        assert!(shared.confirm(8, 2, 1).is_err());
        let row = shared.report().unwrap();
        assert_eq!(row["total"], 2);
        assert_eq!(row["partition"], 0);
        assert_eq!(row["confirmed_partition_offset_range"], json!([3, 8]));

        let mut exclusive = Lane::new(&config, 1, window).unwrap();
        assert!(exclusive.confirm(1, 0, 1).is_err());
        assert!(exclusive.confirm(0, 0, 4).is_ok());
        assert!(exclusive.confirm(5, 4, 1).is_err());
        assert_eq!(exclusive.partition(), 1);
    }
}
