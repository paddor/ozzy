//! One loopback broker, or three, in one directory, provisioned by the explicit
//! steps.
//!
//! The config file is published last, so its presence means provisioning
//! finished. A later run serves the same stores and never formats them again.

mod processes;

use std::{
    fs, io,
    net::TcpListener,
    path::{Path, PathBuf},
};

use ozzy_broker::{
    StartupError, check_config, format_partition_journals, host_resources,
    initialize_broker_identity, initialize_identity, initialize_volumes, load_broker_identity,
    load_deployment,
};
use ozzy_config::{Deployment, ValidatedDeployment};

/// The broker of a single one, and those of three.
const SINGLE: [&str; 1] = ["local"];
const THREE: [&str; 3] = ["broker-0", "broker-1", "broker-2"];
/// The one storage device of each broker.
const DEVICE: &str = "data";
const TOPIC: &str = "orders";
/// A topic whose records may carry a due time.
const DELAYED: &str = "delayed";
/// Where Kafka gateways keep consumer groups.
const GROUPS: &str = ozzy_proto::access::KAFKA_GROUPS_TOPIC;
/// Where they keep transactions, with what is not committed yet.
const TRANSACTIONS: &str = ozzy_proto::access::KAFKA_TRANSACTIONS_TOPIC;

/// Files of one quickstart directory.
struct Paths {
    directory: PathBuf,
    config: PathBuf,
    shared: PathBuf,
    data: PathBuf,
}

impl Paths {
    fn new(directory: PathBuf) -> Self {
        Self {
            config: directory.join("deployment.toml"),
            shared: directory.join("shared.identity"),
            data: directory.join("data"),
            directory,
        }
    }

    /// The local identity of `broker`.
    fn local(&self, broker: &str) -> PathBuf {
        self.directory.join(format!("{broker}.identity"))
    }
}

pub(super) fn run(directory: &Path, three: bool) -> Result<(), StartupError> {
    let paths = prepare(directory, three)?;
    let deployment = load_deployment(&paths.config)?;
    let brokers = brokers(three);
    let found = &deployment.deployment().brokers;
    if !(found.len() == brokers.len() && brokers.iter().all(|name| found.contains_key(*name))) {
        let reason = if three {
            "holds a single broker; choose another directory for three"
        } else {
            "holds three brokers; add --three"
        };
        let error = io::Error::new(io::ErrorKind::InvalidInput, reason);
        return Err(io_error(&paths.directory, error));
    }
    hints(&paths, &deployment, brokers);
    if three {
        return super::runtime()?.block_on(processes::run(&paths));
    }
    let [broker] = SINGLE;
    let checked = check_config(deployment, &paths.shared, broker, &host_resources()?)?;
    let local = load_broker_identity(&checked, &paths.local(broker))?;
    super::runtime()?.block_on(super::serve::run(checked, local, None, &[]))
}

const fn brokers(three: bool) -> &'static [&'static str] {
    if three { &THREE } else { &SINGLE }
}

/// Say what to run beside the brokers.
fn hints(paths: &Paths, deployment: &ValidatedDeployment, brokers: &[&str]) {
    let config = paths.config.display();
    let demo = format!(
        "cargo run --release -p ozzy-broker --example ozzy_demo -- --config {config} \
         --broker {} --identity {}",
        brokers[0],
        paths.shared.display()
    );
    // A directory provisioned before topic `delayed` existed lacks it.
    let delayed = deployment
        .deployment()
        .topics
        .get(DELAYED)
        .is_some_and(|topic| topic.delay.is_some());
    let names = brokers.join(", ");
    let topics = if delayed {
        format!("topics {TOPIC} and {DELAYED}")
    } else {
        format!("topic {TOPIC}")
    };
    println!("Serves {topics} on {names}: {config}");
    println!("Watch it:");
    println!("  cargo run --release -p ozzy-ui -- --config {config}");
    println!("Write and read records:");
    println!("  {demo}");
    if delayed {
        println!("Deliver each record 10 s after writing it:");
        println!("  {demo} --topic {DELAYED} --due-secs 10");
    }
    kafka_hint(paths, deployment, brokers[0]);
    println!("Ctrl-C stops everything here. Run the same command again to restart it.");
}

/// Say how to serve Kafka clients beside `broker`. A directory provisioned
/// before quickstart gave brokers a `kafka` address has none.
fn kafka_hint(paths: &Paths, deployment: &ValidatedDeployment, broker: &str) {
    let endpoints = &deployment.deployment().brokers[broker].endpoints;
    if let Some(address) = &endpoints.kafka {
        let address = address.trim_start_matches("tcp://");
        println!("Serve Kafka clients on {address}:");
        println!(
            "  cargo run --release -p ozzy-kafka -- --config {} --identity {} \
             --broker {broker} --trusted-transport",
            paths.config.display(),
            paths.shared.display()
        );
    }
}

/// Provision a new or empty directory; keep a finished one as it is.
fn prepare(directory: &Path, three: bool) -> Result<Paths, StartupError> {
    match fs::read_dir(directory) {
        Ok(mut entries) => {
            let paths = Paths::new(canonical(directory)?);
            if paths
                .config
                .try_exists()
                .map_err(|e| io_error(&paths.config, e))?
            {
                return Ok(paths);
            }
            if entries.next().is_some() {
                return Err(io_error(
                    &paths.directory,
                    io::Error::new(
                        io::ErrorKind::DirectoryNotEmpty,
                        "holds files but no deployment.toml, so an earlier quickstart stopped \
                         early; remove it and run again",
                    ),
                ));
            }
            provision(paths, three)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            fs::create_dir_all(directory).map_err(|e| io_error(directory, e))?;
            provision(Paths::new(canonical(directory)?), three)
        }
        Err(error) => Err(io_error(directory, error)),
    }
}

fn provision(paths: Paths, three: bool) -> Result<Paths, StartupError> {
    fs::create_dir(&paths.data).map_err(|e| io_error(&paths.data, e))?;
    let text = deployment_text(&paths.data, three, &free_ports()?)?;
    let deployment = Deployment::parse(&text)?.validate()?;
    initialize_identity(&deployment, &paths.shared, uuid::Uuid::now_v7)?;
    for broker in brokers(three) {
        let (deployment, host) = (deployment.clone(), host_resources()?);
        let checked = check_config(deployment, &paths.shared, broker, &host)?;
        let root = &checked.local_broker()?.devices[DEVICE].root;
        fs::create_dir_all(root).map_err(|e| io_error(root, e))?;
        let local = paths.local(broker);
        initialize_broker_identity(&checked, &local, uuid::Uuid::now_v7)?;
        let local = load_broker_identity(&checked, &local)?;
        initialize_volumes(&checked, &local)?;
        super::runtime()?.block_on(format_partition_journals(&checked, &local))?;
    }
    let staged = paths.directory.join("deployment.toml.new");
    fs::write(&staged, text).map_err(|e| io_error(&staged, e))?;
    fs::rename(&staged, &paths.config).map_err(|e| io_error(&paths.config, e))?;
    println!(
        "Provisioned {} in {}.",
        brokers(three).join(", "),
        paths.directory.display()
    );
    Ok(paths)
}

/// Small segments and retention, so formatting writes 192 MiB per broker and a
/// long demo keeps at most about 1 GiB per topic, also on three brokers.
fn deployment_text(data: &Path, three: bool, ports: &Ports) -> Result<String, StartupError> {
    let root = data.to_str().ok_or_else(|| {
        io_error(
            data,
            io::Error::new(io::ErrorKind::InvalidFilename, "path is not UTF-8"),
        )
    })?;
    let root = root.replace('\\', "\\\\").replace('"', "\\\"");
    let (mode, retention) = if three {
        ("three", 64 << 20)
    } else {
        ("single", 256 << 20)
    };
    let brokers = brokers(three).iter().zip(ports);
    let brokers = brokers.map(|(broker, ports)| broker_text(broker, &root, three, *ports));
    let brokers: String = brokers.collect();
    Ok(format!(
        r#"# Written by `ozzy quickstart`: brokers on loopback for trying Ozzy.
[cluster]
mode = "{mode}"
{brokers}
[topics.{TOPIC}]
partitions = 4
segment_bytes = 16777216

[topics.{TOPIC}.retention]
max_bytes = {retention}

[topics.{DELAYED}]
partitions = 4
segment_bytes = 16777216

[topics.{DELAYED}.retention]
max_bytes = {retention}

[topics.{DELAYED}.delay]
max_secs = 3600
max_entries = 1000000

# Consumer groups of Kafka clients, kept by the gateways (ozzy-kafka).
[topics.{GROUPS}]
partitions = 4
segment_bytes = 8388608
max_append_bytes = 1048576

[topics.{GROUPS}.retention]
max_bytes = 67108864

# Transactions of Kafka clients, with what is not committed yet.
[topics.{TRANSACTIONS}]
partitions = 4
segment_bytes = 8388608
max_append_bytes = 1048576

[topics.{TRANSACTIONS}.retention]
max_bytes = 134217728

# Room for topics created while the brokers run, as in ozzy-tui.
[runtime_topics]
max_topics = 64
max_partitions = 256
segment_bytes = 16777216
"#
    ))
}

/// The tables of `broker`, which stores below `root`.
fn broker_text(
    broker: &str,
    root: &str,
    three: bool,
    [peer, data_peer, reader, broker_peer, follower, kafka]: [u16; 6],
) -> String {
    let (between, own) = if three {
        let endpoints = format!(
            "broker_peer = \"tcp://127.0.0.1:{broker_peer}\"\n\
             follower_pub = \"tcp://127.0.0.1:{follower}\"\n"
        );
        (endpoints, format!("/{broker}"))
    } else {
        Default::default()
    };
    format!(
        r#"
[brokers.{broker}.endpoints]
peer = "tcp://127.0.0.1:{peer}"
data_peer = "tcp://127.0.0.1:{data_peer}"
reader_pub = "tcp://127.0.0.1:{reader}"
{between}admin = "ipc://@ozzy-quickstart-{peer}-admin"
kafka = "tcp://127.0.0.1:{kafka}"

[brokers.{broker}.devices.{DEVICE}]
root = "{root}{own}"
controller = "local"

[brokers.{broker}.devices.{DEVICE}.workers]
write_threads = 1
"#
    )
}

/// The loopback ports of up to three brokers.
type Ports = [[u16; 6]; 3];

/// Ports that are free now. The config keeps them for restarts.
fn free_ports() -> Result<Ports, StartupError> {
    let mut ports = Ports::default();
    // Hold all until each has a port, so none repeats.
    let mut held = Vec::new();
    for port in ports.iter_mut().flatten() {
        let socket = TcpListener::bind("127.0.0.1:0").map_err(|e| io_error("127.0.0.1:0", e))?;
        let address = socket.local_addr();
        *port = address.map_err(|e| io_error("127.0.0.1:0", e))?.port();
        held.push(socket);
    }
    Ok(ports)
}

fn canonical(directory: &Path) -> Result<PathBuf, StartupError> {
    fs::canonicalize(directory).map_err(|e| io_error(directory, e))
}

fn io_error(path: impl Into<PathBuf>, source: io::Error) -> StartupError {
    StartupError::Io {
        path: path.into(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    const PORTS: Ports = [
        [7200, 7201, 7202, 7203, 7204, 7205],
        [7210, 7211, 7212, 7213, 7214, 7215],
        [7220, 7221, 7222, 7223, 7224, 7225],
    ];

    #[test]
    fn deployment_validates_and_escapes_the_root() {
        let data = Path::new("/tmp/a \"b\" \\c/data");
        let text = deployment_text(data, false, &PORTS).unwrap();
        let deployment = Deployment::parse(&text).unwrap().validate().unwrap();
        let root = &deployment.deployment().brokers["local"].devices[DEVICE].root;
        assert_eq!(root, data);
        assert_eq!(deployment.deployment().topics[TOPIC].partitions, 4);
        assert!(deployment.deployment().topics[TOPIC].delay.is_none());
        assert!(deployment.deployment().runtime_topics.is_some());
        // What a Kafka gateway needs to serve groups and transactions.
        let broker = &deployment.deployment().brokers["local"];
        let kafka = broker.endpoints.kafka.as_deref();
        assert_eq!(kafka, Some("tcp://127.0.0.1:7205"));
        assert!(deployment.deployment().topics.contains_key(GROUPS));
        assert!(deployment.deployment().topics.contains_key(TRANSACTIONS));
        assert_eq!(
            deployment.deployment().topics[DELAYED]
                .delay
                .unwrap()
                .max_secs,
            3600
        );
    }

    #[test]
    fn three_brokers_have_a_directory_each() {
        let text = deployment_text(Path::new("/tmp/data"), true, &PORTS).unwrap();
        let deployment = Deployment::parse(&text).unwrap().validate().unwrap();
        let brokers = &deployment.deployment().brokers;
        let roots = brokers.values().map(|broker| &broker.devices[DEVICE].root);
        let expected = THREE.map(|name| Path::new("/tmp/data").join(name));
        assert!(roots.eq(&expected));
    }

    #[test]
    fn partial_directory_is_refused_and_left_alone() {
        let directory = tempfile::tempdir().unwrap();
        let stray = directory.path().join("shared.identity");
        fs::write(&stray, "partial").unwrap();
        let error = prepare(directory.path(), false).err().unwrap();
        assert!(error.to_string().contains("no deployment.toml"), "{error}");
        assert_eq!(fs::read_to_string(&stray).unwrap(), "partial");
        assert!(!directory.path().join("data").exists());
    }

    #[test]
    fn free_ports_differ() {
        let ports = free_ports().unwrap();
        let distinct: BTreeSet<_> = ports.as_flattened().iter().collect();
        assert_eq!(distinct.len(), 18);
    }
}
