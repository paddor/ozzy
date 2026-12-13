use super::*;
use std::fmt::Write;

const HOST: &str = "i4i.4xlarge\n7.0.0-1021-aws\nPRETTY_NAME=\"Ubuntu 26.04.1 LTS\"\nModel name:   Intel(R) Xeon(R) Platinum 8375C CPU @ 2.90GHz\n16\ndata ext4 rw,noatime\n";

#[test]
fn reads_releases_hosts_and_yaml_values() {
    let (release, iggy) = manifest(
        "ozzy       790e1790 (crates.io ozzy-broker 0.15.0)\niggy       server-0.10.0 91e02063, features mimalloc\n",
    )
    .unwrap();
    assert_eq!(release.as_deref(), Some("0.15.0"));
    assert_eq!(iggy, "0.10.0");
    let (release, _) =
        manifest("ozzy       caa482cd6cfb26ef (tree)\niggy       server-0.10.0 91e02063\n")
            .unwrap();
    assert!(release.is_none());
    assert!(manifest("ozzy  790e1790\n").is_err());

    let text = format!("== broker-0\n{HOST}== broker-1\n{HOST}== client-0\nWarning: added\n{HOST}");
    assert_eq!(
        hosts(&text).unwrap(),
        (
            1,
            "AWS i4i.4xlarge, Xeon Platinum 8375C, 16 vCPUs, Ubuntu 26.04.1 LTS, ext4".to_owned()
        )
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
fn counts_brokers_in_driver_configurations() {
    let ozzy = "brokers:\n  - id: a\n    peer: tcp://1:7300\n  - id: b\n    peer: tcp://2:7300\n  - id: c\n    peer: tcp://3:7300\ntopics: [omb-0]\n";
    assert_eq!(brokers(ozzy, false).unwrap(), 3);
    let single = "brokers:\n  - id: a\n    peer: tcp://1:7300\n";
    assert_eq!(brokers(single, false).unwrap(), 1);
    let iggy = "# List every node as \"host:port\"\nhosts: [\"10.0.0.1:8090\", \"10.0.0.2:8090\", \"10.0.0.3:8090\"]\n";
    assert_eq!(brokers(iggy, true).unwrap(), 3);
    assert_eq!(brokers("hosts: [\"10.0.0.1:8090\"]\n", true).unwrap(), 1);
    assert!(brokers("topics: [omb-0]\n", false).is_err());
}

fn source(release: Option<&str>, owners: u32, brokers: &str) -> Source {
    let mut source = Source {
        release: release.map(str::to_owned),
        iggy_version: "0.10.0".to_owned(),
        clients: 2,
        host: "AWS i4i.4xlarge".to_owned(),
        ..Source::default()
    };
    source.corpus.set("corpus", "c.json.gz".to_owned()).unwrap();
    source.warmup.add(1);
    source.measurement.add(owners.min(5));
    source
        .ozzy_driver
        .set(
            "Ozzy driver",
            format!("LZ4 APPENDs, {owners} SDK owner threads per client"),
        )
        .unwrap();
    source
        .iggy_driver
        .set("Iggy driver", "topic durability persisted".to_owned())
        .unwrap();
    source
        .ozzy_brokers
        .set("Ozzy brokers", brokers.to_owned())
        .unwrap();
    source
        .iggy_brokers
        .set("Iggy nodes", brokers.to_owned())
        .unwrap();
    source
}

fn workload(sources: (usize, usize)) -> Workload {
    let measure = Measure {
        rate: 1.0,
        p50: 1.0,
        p99: 2.0,
        p999: 3.0,
        wire: None,
    };
    Workload {
        name: "pp-12-50".to_owned(),
        max: false,
        message_bytes: 1000.0,
        iggy: measure,
        ozzy: measure,
        sources,
    }
}

#[test]
fn facts_come_from_the_directories_whose_cells_remain() {
    // An Ozzy-only rerun on a new release replaces every Ozzy cell; Iggy stays.
    let sources = [
        source(Some("0.15.0"), 4, "3"),
        source(Some("0.16.0"), 8, "3"),
    ];
    let facts = facts(&sources, &[workload((1, 0))]).unwrap();
    assert_eq!(facts.ozzy_version.get(), "0.16.0");
    assert_eq!(
        facts.ozzy_driver.get(),
        "LZ4 APPENDs, 8 SDK owner threads per client"
    );
    assert_eq!(facts.brokers, 3);
    assert_eq!(
        facts.hosts.get(),
        "3 brokers and 2 client hosts: AWS i4i.4xlarge"
    );
    assert_eq!(facts.measurement.to_string(), "4-5");

    // Cells from two Ozzy configurations cannot share one series.
    assert!(super::facts(&sources, &[workload((1, 0)), workload((0, 0))]).is_err());
    // A shown tree build needs a shown release beside it.
    let trees = [source(None, 4, "3")];
    assert!(super::facts(&trees, &[workload((0, 0))]).is_err());
    // Single-broker runs; a cluster run cannot join them.
    let single = [
        source(Some("0.16.0"), 8, "1"),
        source(Some("0.16.0"), 8, "3"),
    ];
    let facts = super::facts(&single, &[workload((0, 0))]).unwrap();
    assert_eq!(facts.brokers, 1);
    assert_eq!(
        facts.hosts.get(),
        "1 broker and 2 client hosts: AWS i4i.4xlarge"
    );
    assert!(super::facts(&single, &[workload((0, 1))]).is_err());
}

#[test]
fn repeated_cells_count_by_median_p99() {
    let cell = |p99: f64| Measure {
        rate: p99,
        p50: 1.0,
        p99,
        p999: 30.0,
        wire: None,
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

#[test]
fn wire_rate_averages_producer_samples_inside_the_steady_periods() {
    assert_eq!(steady(30), 3..29);
    assert_eq!(steady(5), 0..5);
    // Nine periods from 23:59:40 keep periods 3..8: 00:00:10 to 00:01:00.
    let omb = "23:59:39.900 [main] INFO Benchmark - start\n\
               23:59:40.000 [main] INFO WorkloadGenerator - ----- Starting benchmark traffic (1m)------\n";
    let mut sar =
        "Linux 7.0.0-1021-aws (ip-10-42-1-1) \t12/13/26 \t_x86_64_\t(16 CPU)\n".to_owned();
    for (time, tx) in [
        ("23:59:50", 9e6),
        ("00:00:10", 9e6),
        ("00:00:20", 1000.0),
        ("00:00:30", 1000.0),
        ("00:00:40", 1000.0),
        ("00:00:50", 1000.0),
        ("00:01:00", 1000.0),
        ("00:01:10", 9e6),
    ] {
        write!(
            sar,
            "\n{time}  IFACE  rxpck/s  txpck/s  rxkB/s  txkB/s\n{time}  lo  1  1  5.0  9e6\n{time}  ens5  1  1  5.0  {tx}\n"
        )
        .unwrap();
    }
    sar.push_str("\nAverage:  ens5  1  1  5.0  77.0\n");
    let mb_s = wire::mean_tx(omb, &sar, steady(9)).unwrap();
    assert!((mb_s - 1.024).abs() < 1e-9, "{mb_s}");
    assert!(wire::mean_tx("no start\n", &sar, steady(9)).is_err());
    let twelve = sar.replace("00:00:20  ens5", "00:00:20  PM  ens5");
    assert!(wire::mean_tx(omb, &twelve, steady(9)).is_err());
    assert!(wire::mean_tx(omb, &sar, 20..25).is_err());
}
