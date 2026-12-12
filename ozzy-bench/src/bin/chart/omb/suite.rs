//! The Iggy OMB suite as Ozzy and Iggy cell pairs, read from AWS runner
//! result directories. Each directory holds one cluster's run: `MANIFEST`,
//! `hosts.txt`, and one cell directory per OMB run with `result.json`,
//! `workload.yaml` and `driver.yaml`. A later directory's pair replaces an
//! earlier pair of its workload; one with another Ozzy setup is noted.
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

/// One workload measured on both systems in the same cluster.
#[derive(Debug)]
pub(super) struct Workload {
    pub(super) name: String,
    /// Offered at the maximum rate instead of a fixed rate.
    pub(super) max: bool,
    pub(super) message_bytes: f64,
    pub(super) iggy: Measure,
    pub(super) ozzy: Measure,
    /// The Ozzy setup of a rerun that differs from the first directory's.
    pub(super) rerun: Option<String>,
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

/// A workload's cells while the directories are read.
#[derive(Debug)]
struct Pair {
    max: bool,
    message_bytes: f64,
    dir: PathBuf,
    /// `workload.yaml`, which both systems must share.
    spec: String,
    iggy: Option<Measure>,
    ozzy: Option<Measure>,
    /// The Ozzy driver's pendingBytes, when set.
    pending: Option<String>,
}

impl Pair {
    /// The Ozzy build and any pending budget, as a footnote names them.
    fn setup(&self, build: &str) -> String {
        match &self.pending {
            Some(bytes) => format!("Ozzy {build}, driver pendingBytes {}", size(bytes)),
            None => format!("Ozzy {build}"),
        }
    }
}

fn size(bytes: &str) -> String {
    match bytes.parse::<u64>() {
        Ok(n) if n >= 1 << 20 && n % (1 << 20) == 0 => format!("{} MiB", n >> 20),
        _ => format!("{bytes} B"),
    }
}

pub(super) fn read(dirs: &[PathBuf]) -> Result<Suite> {
    let mut facts = Facts::default();
    let mut order = Vec::new();
    let mut merged = BTreeMap::<String, Workload>::new();
    let mut main = None;
    for dir in dirs {
        let build = manifest(&fs::read_to_string(dir.join("MANIFEST"))?, &mut facts)?;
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
            read_cell(cell, dir, &mut facts, &mut pairs, &mut names)
                .map_err(|error| format!("{}: {error}", cell.display()))?;
        }
        for name in names {
            let pair = pairs.remove(&name).ok_or("lost workload")?;
            let setup = pair.setup(&build);
            let main = main.get_or_insert_with(|| setup.clone());
            let workload = match (pair.iggy, pair.ozzy) {
                (Some(iggy), Some(ozzy)) => Workload {
                    name: name.clone(),
                    max: pair.max,
                    message_bytes: pair.message_bytes,
                    iggy,
                    ozzy,
                    rerun: (setup != *main).then_some(setup),
                },
                _ => return Err(format!("{name} lacks an Ozzy or Iggy cell").into()),
            };
            if merged.insert(name.clone(), workload).is_none() {
                order.push(name);
            }
        }
    }
    let workloads = order
        .into_iter()
        .map(|name| merged.remove(&name).ok_or_else(|| "lost workload".into()))
        .collect::<Result<Vec<_>>>()?;
    if workloads.is_empty() {
        return Err("no OMB cells".into());
    }
    Ok(Suite { workloads, facts })
}

fn read_cell(
    cell: &Path,
    dir: &Path,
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
            dir: dir.to_owned(),
            spec: spec.clone(),
            iggy: None,
            ozzy: None,
            pending: None,
        }
    });
    if pair.dir != dir {
        return Err("the Ozzy and Iggy cells ran on different clusters".into());
    }
    if pair.spec != spec {
        return Err("the Ozzy and Iggy cells ran different workload specs".into());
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
            pair.pending = yaml(&driver, "pendingBytes").ok().map(str::to_owned);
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
    if slot.replace(measure(&result)?).is_some() {
        return Err("repeated cell".into());
    }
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

/// The Ozzy build of a bundle's `MANIFEST`: its crates.io version, or the
/// commit of a tree build. The first directory must hold a release, which
/// names the chart's Ozzy series; Iggy must be the same everywhere.
fn manifest(text: &str, facts: &mut Facts) -> Result<String> {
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
    let build = match release {
        Some(version) => version.to_owned(),
        None if facts.ozzy_version.0.is_some() => line
            .get(..8)
            .ok_or("MANIFEST has no Ozzy commit")?
            .to_owned(),
        None => return Err("the first directory's Ozzy is not a crates.io release".into()),
    };
    let iggy = field("iggy")?
        .split_whitespace()
        .next()
        .ok_or("MANIFEST has no Iggy version")?;
    if facts.ozzy_version.0.is_none() {
        facts.ozzy_version.set("Ozzy version", build.clone())?;
    }
    facts.iggy_version.set(
        "Iggy version",
        iggy.trim_start_matches("server-").to_owned(),
    )?;
    Ok(build)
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
        // Later directories may hold tree builds, named by commit.
        assert_eq!(
            manifest(
                "ozzy       caa482cd6cfb26ef (tree)\niggy       server-0.10.0 91e02063\n",
                &mut facts
            )
            .unwrap(),
            "caa482cd"
        );
        assert_eq!(size("6291456"), "6 MiB");
        assert_eq!(size("1000"), "1000 B");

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
