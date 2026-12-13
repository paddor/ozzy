//! Wire bytes of a cell's producers: the transmit counters that
//! `sar -n DEV 10` logs on client-0. Client-0 runs the producers: the runner
//! lists it first, and OMB gives the first half of its workers the producers.
use ozzy_bench::automation::Result;
use std::{collections::BTreeMap, fs, ops::Range, path::Path};

/// Seconds per OMB rate period and per `sar` sample.
const PERIOD: f64 = 10.0;
const DAY: f64 = 86_400.0;

/// Mean megabytes per second (10^6 bytes) that client-0 sent over the OMB
/// periods `steady`, counted from the start of the benchmark traffic.
pub(super) fn mb_s(cell: &Path, steady: Range<usize>) -> Result<f64> {
    mean_tx(
        &fs::read_to_string(cell.join("omb.log"))?,
        &fs::read_to_string(cell.join("client-0").join("sar-net.log"))?,
        steady,
    )
}

/// `mb_s` over the texts of `omb.log` and `sar-net.log`. A sample counts when
/// its 10 s lie within the steady periods; interfaces other than `lo` add up.
pub(super) fn mean_tx(omb_log: &str, sar: &str, steady: Range<usize>) -> Result<f64> {
    let start = omb_log
        .lines()
        .find(|line| line.contains("Starting benchmark traffic"))
        .and_then(|line| seconds(line.split_whitespace().next()?))
        .ok_or("omb.log has no benchmark start")?;
    let (from, to) = (steady.start as f64 * PERIOD, steady.end as f64 * PERIOD);
    let mut samples = BTreeMap::<i64, f64>::new();
    for line in sar.lines() {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        let Some(time) = fields.first().and_then(|time| seconds(time)) else {
            continue;
        };
        match fields.get(1).copied() {
            Some("AM" | "PM") => return Err("sar-net.log has 12-hour times".into()),
            None | Some("IFACE" | "lo") => continue,
            Some(_) => {}
        }
        // Seconds from the benchmark start to the sample's end, across midnight.
        let end = (time - start + DAY / 2.0).rem_euclid(DAY) - DAY / 2.0;
        if end - PERIOD < from - 0.5 || end > to + 0.5 {
            continue;
        }
        let tx = fields
            .get(5)
            .and_then(|tx| tx.parse::<f64>().ok())
            .ok_or("sar-net.log line without txkB/s")?;
        *samples.entry(end.round() as i64).or_default() += tx;
    }
    if samples.is_empty() {
        return Err("no sar-net.log samples in the steady periods".into());
    }
    // sar counts kilobytes of 1024 bytes.
    Ok(samples.values().sum::<f64>() / samples.len() as f64 * 1024.0 / 1e6)
}

/// Seconds of the day of `HH:MM:SS` with optional fractional seconds.
fn seconds(time: &str) -> Option<f64> {
    let mut parts = time.split(':');
    let (hours, minutes, seconds) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || hours.len() != 2 || minutes.len() != 2 {
        return None;
    }
    let (hours, minutes) = (hours.parse::<u32>().ok()?, minutes.parse::<u32>().ok()?);
    let seconds = seconds.parse::<f64>().ok()?;
    Some(f64::from(hours * 3600 + minutes * 60) + seconds)
}
