//! The Iggy OMB suite as Ozzy and Iggy cell pairs, read from AWS runner
//! result directories. Each directory holds one cluster's run: `MANIFEST`,
//! `hosts.txt`, and one cell directory per OMB run with `result.json`,
//! `workload.yaml` and `driver.yaml`. A later directory's cells replace the
//! earlier cell of their system and workload. Repeated cells of one system
//! and workload in one directory count by their median publish P99. The run
//! conditions come from the directories whose cells remain.
use ozzy_bench::automation::{Result, finite};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    ops::Range,
    path::{Path, PathBuf},
};

mod wire;

/// Publish rate and latency of one system on one workload.
#[derive(Clone, Copy, Debug)]
pub(super) struct Measure {
    /// Mean records/s over the steady OMB periods.
    pub(super) rate: f64,
    pub(super) p50: f64,
    pub(super) p99: f64,
    pub(super) p999: f64,
    /// Megabytes per second the producer host sent over the steady periods;
    /// maximum-rate cells only.
    pub(super) wire: Option<f64>,
}

/// One workload measured on both systems.
#[derive(Debug)]
pub(super) struct Workload {
    pub(super) name: String,
    /// Offered at the maximum rate instead of a fixed rate.
    pub(super) max: bool,
    pub(super) message_bytes: f64,
    pub(super) iggy: Measure,
    pub(super) ozzy: Measure,
    /// Indexes of the directories that measured `ozzy` and `iggy`.
    pub(super) sources: (usize, usize),
}

/// A run condition every source must repeat.
#[derive(Debug, Default)]
pub(super) struct Shared(Option<String>);

impl Shared {
    fn set(&mut self, what: &str, value: String) -> Result<()> {
        match &self.0 {
            Some(old) if *old != value => {
                Err(format!("runs differ in {what}: {old} vs {value}").into())
            }
            _ => {
                self.0 = Some(value);
                Ok(())
            }
        }
    }

    pub(super) fn get(&self) -> &str {
        self.0.as_deref().unwrap_or("")
    }
}

/// Minutes that vary by workload, from the shortest to the longest.
#[derive(Debug, Default)]
pub(super) struct Span(Option<(u32, u32)>);

impl Span {
    fn add(&mut self, value: u32) {
        let (low, high) = self.0.unwrap_or((value, value));
        self.0 = Some((low.min(value), high.max(value)));
    }

    fn merge(&mut self, other: &Span) {
        if let Some((low, high)) = other.0 {
            self.add(low);
            self.add(high);
        }
    }
}

impl std::fmt::Display for Span {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some((low, high)) if low < high => write!(f, "{low}-{high}"),
            Some((value, _)) => write!(f, "{value}"),
            None => Ok(()),
        }
    }
}

/// Conditions of the whole suite, for the chart subtitle and footer.
#[derive(Debug, Default)]
pub(super) struct Facts {
    pub(super) ozzy_version: Shared,
    pub(super) iggy_version: Shared,
    pub(super) hosts: Shared,
    pub(super) corpus: Shared,
    pub(super) warmup: Span,
    pub(super) measurement: Span,
    pub(super) ozzy_driver: Shared,
    pub(super) iggy_driver: Shared,
    /// Brokers serving every run: 1 (one broker, one Iggy node) or 3.
    pub(super) brokers: usize,
}

#[derive(Debug)]
pub(super) struct Suite {
    /// In the order the runs first measured them.
    pub(super) workloads: Vec<Workload>,
    pub(super) facts: Facts,
}

/// What one result directory says about its runs.
#[derive(Debug, Default)]
struct Source {
    /// Its Ozzy's crates.io release; `None` for a tree build.
    release: Option<String>,
    iggy_version: String,
    /// Client host count and the description every host shares.
    clients: usize,
    host: String,
    corpus: Shared,
    warmup: Span,
    measurement: Span,
    ozzy_driver: Shared,
    iggy_driver: Shared,
    /// Brokers the driver configurations list, per system.
    ozzy_brokers: Shared,
    iggy_brokers: Shared,
}

/// A workload's cells in one directory.
#[derive(Debug)]
struct Pair {
    max: bool,
    message_bytes: f64,
    /// `workload.yaml`, which every cell of the workload must share.
    spec: String,
    iggy: Vec<Measure>,
    ozzy: Vec<Measure>,
}

/// Workloads merged over the directories, in the order runs first measured
/// them, each with the `workload.yaml` its later cells must repeat.
#[derive(Default)]
struct Merged {
    order: Vec<String>,
    workloads: BTreeMap<String, (Workload, String)>,
}

impl Merged {
    /// Add directory `source`'s cells of a workload. A known workload takes
    /// the systems the directory measured; a new one needs both.
    fn add(&mut self, name: String, pair: Pair, source: usize) -> Result<()> {
        let (iggy, ozzy) = (median(pair.iggy), median(pair.ozzy));
        if let Some((workload, spec)) = self.workloads.get_mut(&name) {
            if *spec != pair.spec {
                return Err(format!("{name} ran another workload spec").into());
            }
            if let Some(ozzy) = ozzy {
                workload.ozzy = ozzy;
                workload.sources.0 = source;
            }
            if let Some(iggy) = iggy {
                workload.iggy = iggy;
                workload.sources.1 = source;
            }
            return Ok(());
        }
        let (Some(iggy), Some(ozzy)) = (iggy, ozzy) else {
            return Err(format!("{name} lacks an Ozzy or Iggy cell").into());
        };
        let workload = Workload {
            name: name.clone(),
            max: pair.max,
            message_bytes: pair.message_bytes,
            iggy,
            ozzy,
            sources: (source, source),
        };
        self.workloads.insert(name.clone(), (workload, pair.spec));
        self.order.push(name);
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<Workload>> {
        self.order
            .iter()
            .map(|name| {
                self.workloads
                    .remove(name)
                    .map(|(workload, _)| workload)
                    .ok_or_else(|| "lost workload".into())
            })
            .collect()
    }
}

pub(super) fn read(dirs: &[PathBuf]) -> Result<Suite> {
    let mut sources = Vec::new();
    let mut merged = Merged::default();
    for (index, dir) in dirs.iter().enumerate() {
        let mut source = Source::default();
        (source.release, source.iggy_version) =
            manifest(&fs::read_to_string(dir.join("MANIFEST"))?)?;
        (source.clients, source.host) = hosts(&fs::read_to_string(dir.join("hosts.txt"))?)
            .map_err(|error| format!("{}: {error}", dir.display()))?;
        let mut cells = fs::read_dir(dir)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<std::io::Result<Vec<_>>>()?;
        cells.sort();
        let mut pairs = BTreeMap::<String, Pair>::new();
        let mut names = Vec::new();
        for cell in cells
            .iter()
            .filter(|cell| cell.join("result.json").is_file())
        {
            read_cell(cell, &mut source, &mut pairs, &mut names)
                .map_err(|error| format!("{}: {error}", cell.display()))?;
        }
        for name in names {
            let pair = pairs.remove(&name).ok_or("lost workload")?;
            merged
                .add(name, pair, index)
                .map_err(|error| format!("{}: {error}", dir.display()))?;
        }
        sources.push(source);
    }
    let workloads = merged.finish()?;
    if workloads.is_empty() {
        return Err("no OMB cells".into());
    }
    let facts = facts(&sources, &workloads)?;
    Ok(Suite { workloads, facts })
}

/// The conditions of the directories whose cells remain. The last of them
/// with an Ozzy crates.io release names the Ozzy series.
fn facts(sources: &[Source], workloads: &[Workload]) -> Result<Facts> {
    let ozzy: BTreeSet<usize> = workloads.iter().map(|w| w.sources.0).collect();
    let iggy: BTreeSet<usize> = workloads.iter().map(|w| w.sources.1).collect();
    let mut facts = Facts::default();
    let (mut brokers, mut clients, mut host) = <(Shared, Shared, Shared)>::default();
    for source in ozzy.iter().map(|&index| &sources[index]) {
        facts
            .ozzy_driver
            .set("Ozzy driver", source.ozzy_driver.get().to_owned())?;
        brokers.set("brokers", source.ozzy_brokers.get().to_owned())?;
    }
    for source in iggy.iter().map(|&index| &sources[index]) {
        facts
            .iggy_version
            .set("Iggy version", source.iggy_version.clone())?;
        facts
            .iggy_driver
            .set("Iggy driver", source.iggy_driver.get().to_owned())?;
        brokers.set("brokers", source.iggy_brokers.get().to_owned())?;
    }
    for source in ozzy.union(&iggy).map(|&index| &sources[index]) {
        facts
            .corpus
            .set("payload corpus", source.corpus.get().to_owned())?;
        facts.warmup.merge(&source.warmup);
        facts.measurement.merge(&source.measurement);
        clients.set("client hosts", source.clients.to_string())?;
        host.set("host", source.host.clone())?;
    }
    let release = ozzy
        .iter()
        .rev()
        .find_map(|&index| sources[index].release.clone())
        .ok_or("no shown Ozzy run is a crates.io release")?;
    facts.ozzy_version.set("Ozzy version", release)?;
    facts.brokers = brokers.get().parse()?;
    let brokers = match facts.brokers {
        1 => "1 broker",
        3 => "3 brokers",
        other => return Err(format!("runs on {other} brokers").into()),
    };
    facts.hosts.set(
        "hosts",
        format!(
            "{brokers} and {} client hosts: {}",
            clients.get(),
            host.get()
        ),
    )?;
    Ok(facts)
}

/// The cell with the median publish P99, the lower one of an even count.
fn median(mut cells: Vec<Measure>) -> Option<Measure> {
    cells.sort_by(|a, b| a.p99.total_cmp(&b.p99));
    cells.get(cells.len().checked_sub(1)? / 2).copied()
}

fn read_cell(
    cell: &Path,
    source: &mut Source,
    pairs: &mut BTreeMap<String, Pair>,
    order: &mut Vec<String>,
) -> Result<()> {
    let result: Value = serde_json::from_str(&fs::read_to_string(cell.join("result.json"))?)?;
    let workload = result["workload"].as_str().ok_or("missing OMB workload")?;
    let name = workload
        .split(" / ")
        .next()
        .and_then(|name| name.strip_prefix("omb-"))
        .ok_or("workload outside the Iggy OMB suite")?;
    let spec = fs::read_to_string(cell.join("workload.yaml"))?;
    spec_facts(&spec, source)?;
    let pair = pairs.entry(name.to_owned()).or_insert_with(|| {
        order.push(name.to_owned());
        Pair {
            max: workload.ends_with(" / max rate"),
            message_bytes: 0.0,
            spec: spec.clone(),
            iggy: Vec::new(),
            ozzy: Vec::new(),
        }
    });
    if pair.spec != spec {
        return Err("the cells of one workload ran different workload specs".into());
    }
    pair.message_bytes = finite(&result["messageSize"])?;
    let max = pair.max;
    let driver = fs::read_to_string(cell.join("driver.yaml"))?;
    let slot = match result["driver"].as_str().unwrap_or("") {
        name if name.starts_with("Ozzy") => {
            source.ozzy_driver.set(
                "Ozzy driver",
                format!(
                    "{} APPENDs, {} SDK owner threads per client",
                    yaml(&driver, "compression")?.to_uppercase(),
                    yaml(&driver, "ownerThreads")?
                ),
            )?;
            source
                .ozzy_brokers
                .set("Ozzy brokers", brokers(&driver, false)?.to_string())?;
            &mut pair.ozzy
        }
        name if name.starts_with("Iggy") => {
            source.iggy_driver.set(
                "Iggy driver",
                format!("topic durability {}", yaml(&driver, "durability")?),
            )?;
            source
                .iggy_brokers
                .set("Iggy nodes", brokers(&driver, true)?.to_string())?;
            &mut pair.iggy
        }
        other => return Err(format!("unknown OMB driver {other:?}").into()),
    };
    let mut measure = measure(&result)?;
    if max {
        let periods = result["publishRate"].as_array().map_or(0, Vec::len);
        measure.wire = Some(wire::mb_s(cell, steady(periods))?);
    }
    slot.push(measure);
    Ok(())
}

/// Brokers a driver configuration lists: Ozzy `brokers:` entries (`- id:`),
/// Iggy `hosts:` addresses.
fn brokers(driver: &str, iggy: bool) -> Result<usize> {
    let count = if iggy {
        yaml(driver, "hosts")?
            .trim_matches(['[', ']'])
            .split(',')
            .filter(|host| !host.trim().is_empty())
            .count()
    } else {
        driver
            .lines()
            .filter(|line| line.trim_start().starts_with("- id:"))
            .count()
    };
    if count == 0 {
        return Err("the driver lists no brokers".into());
    }
    Ok(count)
}

/// The payload corpus and durations of a `workload.yaml`.
fn spec_facts(spec: &str, source: &mut Source) -> Result<()> {
    let corpus = yaml(spec, "payloadCorpusFile")?;
    source.corpus.set(
        "payload corpus",
        corpus.rsplit('/').next().unwrap_or(corpus).to_owned(),
    )?;
    source
        .warmup
        .add(yaml(spec, "warmupDurationMinutes")?.parse()?);
    source
        .measurement
        .add(yaml(spec, "testDurationMinutes")?.parse()?);
    Ok(())
}

fn measure(result: &Value) -> Result<Measure> {
    let rates = result["publishRate"]
        .as_array()
        .ok_or("missing OMB publish rates")?
        .iter()
        .map(finite)
        .collect::<Result<Vec<_>>>()?;
    let steady = &rates[steady(rates.len())];
    if steady.is_empty() {
        return Err("no OMB publish periods".into());
    }
    let latency = |key: &str| finite(&result[format!("aggregatedPublishLatency{key}pct")]);
    Ok(Measure {
        rate: steady.iter().sum::<f64>() / steady.len() as f64,
        p50: latency("50")?,
        p99: latency("99")?,
        p999: latency("999")?,
        wire: None,
    })
}

/// The steady periods of `periods` OMB rate periods of 10 s: the first three
/// and the last ramp.
pub(super) fn steady(periods: usize) -> Range<usize> {
    if periods > 6 {
        3..periods - 1
    } else {
        0..periods
    }
}

/// The unquoted value of the first `key:` line, ignoring indentation.
fn yaml<'a>(text: &'a str, key: &str) -> Result<&'a str> {
    text.lines()
        .find_map(|line| line.trim().strip_prefix(key)?.strip_prefix(':'))
        .map(|value| value.trim().trim_matches('"'))
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("missing {key}").into())
}

/// A bundle's `MANIFEST`: its Ozzy crates.io release (`None` for a tree
/// build) and its Iggy version.
fn manifest(text: &str) -> Result<(Option<String>, String)> {
    let field = |key: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix(char::is_whitespace))
            .map(str::trim)
            .ok_or_else(|| format!("MANIFEST has no {key} line"))
    };
    let release = field("ozzy")?
        .split_once("ozzy-broker ")
        .map(|(_, version)| version.trim_end_matches(')').to_owned());
    let iggy = field("iggy")?
        .split_whitespace()
        .next()
        .ok_or("MANIFEST has no Iggy version")?;
    Ok((release, iggy.trim_start_matches("server-").to_owned()))
}

/// A run's client host count and one description for all its hosts, which
/// must share one instance type, CPU, OS and data file system. Brokers come
/// from the driver configurations: single-broker runs may leave hosts idle.
fn hosts(text: &str) -> Result<(usize, String)> {
    let mut clients = 0;
    let mut host = Shared::default();
    for section in text.split("== ").skip(1) {
        let (role, body) = section.split_once('\n').ok_or("empty host section")?;
        if role.starts_with("client-") {
            clients += 1;
        } else if !role.starts_with("broker-") {
            return Err(format!("unknown host {role}").into());
        }
        let lines = body.lines().filter(|line| !line.starts_with("Warning:"));
        let line = |prefix: &str| {
            lines
                .clone()
                .find_map(|line| line.strip_prefix(prefix))
                .map(str::trim)
                .ok_or_else(|| format!("{role} has no {prefix}"))
        };
        let kind = lines.clone().next().ok_or("host has no instance type")?;
        let cpu = line("Model name:")?
            .replace("(R)", "")
            .replace("Intel ", "")
            .split(" CPU @")
            .next()
            .unwrap_or("")
            .to_owned();
        let vcpus = lines
            .clone()
            .find(|line| line.parse::<u32>().is_ok())
            .ok_or("host has no CPU count")?;
        let os = line("PRETTY_NAME=")?.trim_matches('"');
        let fs = line("data ")?
            .split_whitespace()
            .next()
            .ok_or("host has no data file system")?;
        host.set(
            "host",
            format!("AWS {kind}, {cpu}, {vcpus} vCPUs, {os}, {fs}"),
        )?;
    }
    Ok((clients, host.get().to_owned()))
}

#[cfg(test)]
mod tests;
