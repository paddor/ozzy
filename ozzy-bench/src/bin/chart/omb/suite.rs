//! The Iggy OMB suite as Ozzy and Iggy cell pairs, read from AWS runner
//! result directories. Each directory holds one cluster's run: `MANIFEST`,
//! `hosts.txt`, and one cell directory per OMB run with `result.json`,
//! `workload.yaml` and `driver.yaml`. A later directory's cells replace the
//! earlier cell of their system and workload. Repeated cells of one system
//! and workload in one directory count by their median publish P99.
use ozzy_bench::automation::{Result, finite};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

/// Publish rate and latency of one system on one workload.
#[derive(Clone, Copy, Debug)]
pub(super) struct Measure {
    /// Mean records/s over the steady OMB periods.
    pub(super) rate: f64,
    pub(super) p50: f64,
    pub(super) p99: f64,
    pub(super) p999: f64,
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
}

#[derive(Debug)]
pub(super) struct Suite {
    /// In the order the runs first measured them.
    pub(super) workloads: Vec<Workload>,
    pub(super) facts: Facts,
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
    /// Add one directory's cells of a workload. A known workload takes the
    /// systems the directory measured; a new one needs both.
    fn add(&mut self, name: String, pair: Pair) -> Result<()> {
        let (iggy, ozzy) = (median(pair.iggy), median(pair.ozzy));
        if let Some((workload, spec)) = self.workloads.get_mut(&name) {
            if *spec != pair.spec {
                return Err(format!("{name} ran another workload spec").into());
            }
            workload.iggy = iggy.unwrap_or(workload.iggy);
            workload.ozzy = ozzy.unwrap_or(workload.ozzy);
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
    let mut facts = Facts::default();
    let mut merged = Merged::default();
    for dir in dirs {
        manifest(&fs::read_to_string(dir.join("MANIFEST"))?, &mut facts)?;
        facts
            .hosts
            .set("hosts", hosts(&fs::read_to_string(dir.join("hosts.txt"))?)?)?;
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
            read_cell(cell, &mut facts, &mut pairs, &mut names)
                .map_err(|error| format!("{}: {error}", cell.display()))?;
        }
        for name in names {
            let pair = pairs.remove(&name).ok_or("lost workload")?;
            merged
                .add(name, pair)
                .map_err(|error| format!("{}: {error}", dir.display()))?;
        }
    }
    let workloads = merged.finish()?;
    if workloads.is_empty() {
        return Err("no OMB cells".into());
    }
    Ok(Suite { workloads, facts })
}

/// The cell with the median publish P99, the lower one of an even count.
fn median(mut cells: Vec<Measure>) -> Option<Measure> {
    cells.sort_by(|a, b| a.p99.total_cmp(&b.p99));
    cells.get(cells.len().checked_sub(1)? / 2).copied()
}

fn read_cell(
    cell: &Path,
    facts: &mut Facts,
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
    spec_facts(&spec, facts)?;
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
    let driver = fs::read_to_string(cell.join("driver.yaml"))?;
    let slot = match result["driver"].as_str().unwrap_or("") {
        name if name.starts_with("Ozzy") => {
            facts.ozzy_driver.set(
                "Ozzy driver",
                format!(
                    "{} APPENDs, {} SDK owner threads per client",
                    yaml(&driver, "compression")?.to_uppercase(),
                    yaml(&driver, "ownerThreads")?
                ),
            )?;
            &mut pair.ozzy
        }
        name if name.starts_with("Iggy") => {
            facts.iggy_driver.set(
                "Iggy driver",
                format!("topic durability {}", yaml(&driver, "durability")?),
            )?;
            &mut pair.iggy
        }
        other => return Err(format!("unknown OMB driver {other:?}").into()),
    };
    slot.push(measure(&result)?);
    Ok(())
}

/// The payload corpus and durations of a `workload.yaml`.
fn spec_facts(spec: &str, facts: &mut Facts) -> Result<()> {
    let corpus = yaml(spec, "payloadCorpusFile")?;
    facts.corpus.set(
        "payload corpus",
        corpus.rsplit('/').next().unwrap_or(corpus).to_owned(),
    )?;
    facts
        .warmup
        .add(yaml(spec, "warmupDurationMinutes")?.parse()?);
    facts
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
    // OMB reports one rate per 10 s period; the first three and the last ramp.
    let steady = if rates.len() > 6 {
        &rates[3..rates.len() - 1]
    } else {
        &rates[..]
    };
    if steady.is_empty() {
        return Err("no OMB publish periods".into());
    }
    let latency = |key: &str| finite(&result[format!("aggregatedPublishLatency{key}pct")]);
    Ok(Measure {
        rate: steady.iter().sum::<f64>() / steady.len() as f64,
        p50: latency("50")?,
        p99: latency("99")?,
        p999: latency("999")?,
    })
}

/// The unquoted value of the first `key:` line, ignoring indentation.
fn yaml<'a>(text: &'a str, key: &str) -> Result<&'a str> {
    text.lines()
        .find_map(|line| line.trim().strip_prefix(key)?.strip_prefix(':'))
        .map(|value| value.trim().trim_matches('"'))
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("missing {key}").into())
}

/// Versions from a bundle's `MANIFEST`. The first directory must hold an Ozzy
/// release, which names the chart's Ozzy series; later ones may hold tree
/// builds. Iggy must be the same everywhere.
fn manifest(text: &str, facts: &mut Facts) -> Result<()> {
    let field = |key: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix(char::is_whitespace))
            .map(str::trim)
            .ok_or_else(|| format!("MANIFEST has no {key} line"))
    };
    let line = field("ozzy")?;
    let release = line
        .split_once("ozzy-broker ")
        .map(|(_, version)| version.trim_end_matches(')'));
    match release {
        Some(version) if facts.ozzy_version.0.is_none() => {
            facts.ozzy_version.set("Ozzy version", version.to_owned())?;
        }
        None if facts.ozzy_version.0.is_none() => {
            return Err("the first directory's Ozzy is not a crates.io release".into());
        }
        _ => {}
    }
    let iggy = field("iggy")?
        .split_whitespace()
        .next()
        .ok_or("MANIFEST has no Iggy version")?;
    facts.iggy_version.set(
        "Iggy version",
        iggy.trim_start_matches("server-").to_owned(),
    )
}

/// One subtitle for a run's hosts, which must share one instance type, CPU,
/// OS and data file system.
fn hosts(text: &str) -> Result<String> {
    let mut brokers = 0;
    let mut clients = 0;
    let mut host = Shared::default();
    for section in text.split("== ").skip(1) {
        let (role, body) = section.split_once('\n').ok_or("empty host section")?;
        if role.starts_with("broker-") {
            brokers += 1;
        } else if role.starts_with("client-") {
            clients += 1;
        } else {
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
    Ok(format!(
        "{brokers} brokers and {clients} client hosts: {}",
        host.get()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_releases_hosts_and_yaml_values() {
        let mut facts = Facts::default();
        manifest(
            "ozzy       790e1790 (crates.io ozzy-broker 0.15.0)\niggy       server-0.10.0 91e02063, features mimalloc\n",
            &mut facts,
        )
        .unwrap();
        assert_eq!(facts.ozzy_version.get(), "0.15.0");
        assert_eq!(facts.iggy_version.get(), "0.10.0");
        assert!(
            manifest(
                "ozzy  790e1790\niggy server-0.10.0\n",
                &mut Facts::default()
            )
            .is_err()
        );
        // Later directories may hold tree builds.
        manifest(
            "ozzy       caa482cd6cfb26ef (tree)\niggy       server-0.10.0 91e02063\n",
            &mut facts,
        )
        .unwrap();

        let host = "i4i.4xlarge\n7.0.0-1021-aws\nPRETTY_NAME=\"Ubuntu 26.04.1 LTS\"\nModel name:   Intel(R) Xeon(R) Platinum 8375C CPU @ 2.90GHz\n16\ndata ext4 rw,noatime\n";
        let text = format!("== broker-0\n{host}== client-0\nWarning: added\n{host}");
        assert_eq!(
            hosts(&text).unwrap(),
            "1 brokers and 1 client hosts: AWS i4i.4xlarge, Xeon Platinum 8375C, 16 vCPUs, Ubuntu 26.04.1 LTS, ext4"
        );
        let other = text.replace(
            "client-0\nWarning: added\ni4i.4xlarge",
            "client-0\ni4i.large",
        );
        assert!(hosts(&other).is_err());

        let driver = "# durability: commented\ntopicOptions:\n  durability: \"persisted\"\n";
        assert_eq!(yaml(driver, "durability").unwrap(), "persisted");
        assert!(yaml(driver, "compression").is_err());
    }

    #[test]
    fn repeated_cells_count_by_median_p99() {
        let cell = |p99: f64| Measure {
            rate: p99,
            p50: 1.0,
            p99,
            p999: 30.0,
        };
        assert!(median(Vec::new()).is_none());
        let three = median(vec![cell(15.0), cell(14.5), cell(30.0)]).unwrap();
        assert!((three.rate - 15.0).abs() < 1e-9);
        let four = median(vec![cell(15.1), cell(14.5), cell(14.8), cell(14.7)]).unwrap();
        assert!((four.rate - 14.7).abs() < 1e-9);
    }

    #[test]
    fn steady_rate_skips_ramp_periods() {
        let mut result = serde_json::json!({
            "publishRate": [1.0, 2.0, 3.0, 10.0, 20.0, 30.0, 0.5],
            "aggregatedPublishLatency50pct": 1.0,
            "aggregatedPublishLatency99pct": 2.0,
            "aggregatedPublishLatency999pct": 3.0,
        });
        let measure = measure(&result).unwrap();
        assert!((measure.rate - 20.0).abs() < 1e-9);
        assert!((measure.p999 - 3.0).abs() < 1e-9);
        result["aggregatedPublishLatency99pct"] = serde_json::json!(-1.0);
        assert!(super::measure(&result).is_err());
    }
}
