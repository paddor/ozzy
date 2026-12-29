//! Memory the run reserves before it starts: client windows, brokers, and the
//! memory storage image.

use super::super::super::{Result, error};
use super::Config;

impl Config {
    pub(in super::super) fn preflight_memory(&self) -> Result<()> {
        let mem = std::fs::read_to_string("/proc/meminfo")?;
        let available: u64 = mem
            .lines()
            .find_map(|line| line.strip_prefix("MemAvailable:"))
            .and_then(|line| line.split_whitespace().next())
            .ok_or_else(|| error("missing available memory"))?
            .parse()?;
        let required = self.memory_reservation_bytes();
        if required > available * 1024 {
            return Err(error(format!(
                "timed native workload reserves {required} bytes including client windows and safety reserve; only {} available",
                available * 1024
            )));
        }
        Ok(())
    }

    /// Memory media bound per broker. One file holds at most a segment or a
    /// checkpoint image; the total counts dirty and durable copies.
    pub(in super::super) fn memory_image(&self) -> Result<ozzy_io::simulation::ImageLimits> {
        const MIB: usize = 1024 * 1024;
        let total = usize::try_from(self.args.memory_mib)? * MIB;
        let file = (self.args.segment_mib * MIB).max(256 * MIB);
        if file > total {
            return Err(error("broker memory image smaller than one segment"));
        }
        Ok(ozzy_io::simulation::ImageLimits {
            nodes: 4096,
            directory_entries: 16384,
            file_bytes: file,
            total_bytes: total,
        })
    }

    fn memory_media_bytes(&self) -> u64 {
        if self.args.memory_storage {
            self.args.system.brokers() as u64 * self.args.memory_mib * 1024 * 1024
        } else {
            0
        }
    }

    pub(super) fn memory_reservation_bytes(&self) -> u64 {
        self.native.as_ref().map_or_else(
            || self.external_reservation_bytes(),
            |native| native.reservation_bytes + self.memory_media_bytes(),
        )
    }

    /// One request per writer, reader windows, one body pool per lane, and a
    /// fixed safety reserve. The external broker already runs when
    /// `MemAvailable` is sampled.
    fn external_reservation_bytes(&self) -> u64 {
        let record_bytes = self.args.record_bytes as u64;
        let readers = self.reader_slots();
        self.writers as u64 * self.args.request_records.max(1024) as u64 * record_bytes * 8
            + readers as u64 * self.reader_records() as u64 * record_bytes * 8
            + (self.writers + readers) as u64 * super::super::producer::payload_pool_bytes(self)
            + 1024 * 1024 * 1024
    }
}
