//! Real Kafka clients against gateways beside real brokers over TCP, on
//! memory storage: franz-go, Sarama, kafka-python, librdkafka (through
//! confluent-kafka), and the Java client. Each produces checked records
//! with every codec it is given, then reads every partition back from its
//! start without a consumer group. Then two members of a consumer group
//! read them in turn: the second resumes where the first committed, and
//! admin clients delete the group. A fault run kills a group member and
//! stops the broker beside the group's coordinator.
//! `scripts/check-kafka.sh` builds the clients and runs this target.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use futures::{FutureExt, future::select_all};
use ozzy::client::Compression;
use ozzy_config::DeploymentMode;
use ozzy_kafka::groups::topic::{self, Declared};
use ozzy_kafka::{Settings, gateway::Gateway};
use ozzy_sim::broker::Cluster;
use std::{path::Path, process::Stdio, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::{net::TcpListener, process::Command};

/// The test deployment's topic.
const TOPIC: &str = "orders";

/// Records each client produces per codec.
const COUNT: &str = "2000";

/// Codecs each client produces with, in turn.
const CODECS: &str = "none,gzip,snappy,lz4,zstd";

/// Longest one client may run. Each stops itself after 120 s.
const CLIENT_WAIT: Duration = Duration::from_secs(150);

/// Each client: its name and the command that starts it, before the
/// shared arguments.
fn clients() -> Vec<(&'static str, Vec<String>)> {
    let set = |key: &str| {
        std::env::var(key).unwrap_or_else(|_| panic!("{key} is unset: run scripts/check-kafka.sh"))
    };
    let go = set("OZZY_TEST_KAFKA_GO");
    let python = set("OZZY_TEST_KAFKA_PYTHON");
    let classpath = set("OZZY_TEST_KAFKA_JAVA_CLASSPATH");
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("clients");
    let path = |file: &str| dir.join(file).display().to_string();
    let python = |client: &str| {
        let script = path("python/clients.py");
        vec![python.clone(), "-I".into(), script, client.into()]
    };
    let java = vec![
        "java".into(),
        "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn".into(),
        "-cp".into(),
        classpath,
        path("java/Clients.java"),
        "java".into(),
    ];
    vec![
        ("franz-go", vec![go.clone(), "franz".into()]),
        ("Sarama", vec![go, "sarama".into()]),
        ("kafka-python", python("kafka-python")),
        ("librdkafka", python("confluent")),
        ("Java", java),
    ]
}

/// Run one client against the gateway at `bootstrap` and check it passed.
async fn run(name: &str, command: &[String], bootstrap: &str) {
    let mut client = Command::new(&command[0]);
    client
        .args(&command[1..])
        .args([bootstrap, TOPIC, COUNT, CODECS])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(CLIENT_WAIT, client.output())
        .await
        .unwrap_or_else(|_| panic!("{name} did not finish"))
        .unwrap_or_else(|error| panic!("{name} did not start: {error}"));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.starts_with("ok "),
        "{name} failed ({}):\n{stdout}\n{stderr}",
        output.status
    );
}

/// A groups topic shaped like the test topic, retained by bytes only.
fn declare_groups(deployment: &mut ozzy_config::Deployment) {
    let mut kept = deployment.topics[TOPIC].clone();
    kept.retention = ozzy_config::TopicRetention {
        max_age_secs: None,
        max_bytes: Some(8 * kept.segment_bytes),
    };
    deployment.topics.insert(topic::NAME.to_owned(), kept);
}

/// One gateway beside each broker, with the listener it serves; the first
/// gateway's address bootstraps the clients.
async fn connect(brokers: &Cluster) -> (Vec<Gateway>, Vec<TcpListener>, Vec<String>) {
    let (checked, _) = &brokers.configs[0];
    let deployment = checked.deployment.deployment();
    let mut listeners = Vec::new();
    for _ in &brokers.configs {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let gateways: Vec<_> = (listeners.iter().enumerate())
        .map(|(index, listener)| {
            let address = listener.local_addr().unwrap().to_string();
            (brokers.node(index), address)
        })
        .collect();
    let mut connected = Vec::new();
    for (node, listen) in &gateways {
        let settings = Settings {
            node: *node,
            listen: listen.clone(),
            gateways: gateways.clone(),
            brokers: checked.broker_addresses().unwrap(),
            cluster: "kafka-clients".to_owned(),
            topics: vec![TOPIC.to_owned()],
            // Routes of the groups topic too.
            partitions: (deployment.topics.values())
                .map(|topic| topic.partitions as usize)
                .sum(),
            groups: Some(Declared {
                partitions: deployment.topics[topic::NAME].partitions,
                segment_bytes: deployment.topics[topic::NAME].segment_bytes,
                max_age_secs: None,
                max_bytes: deployment.topics[topic::NAME].retention.max_bytes,
                delayed: false,
            }),
        };
        let gateway = Gateway::connect(&settings, Compression::Lz4).await;
        connected.push(gateway.unwrap());
    }
    let addresses = gateways.into_iter().map(|(_, address)| address).collect();
    (connected, listeners, addresses)
}

/// One gateway beside each broker of a `mode` deployment; every client in
/// turn bootstraps from the first.
async fn every_client(mode: DeploymentMode) {
    let clients = clients();
    let network = ozzy_sim::broker::network::cluster_configured;
    let brokers = network(mode, "tcp", 256 * 1024 * 1024, None, declare_groups).await;
    let (connected, listeners, addresses) = connect(&brokers).await;
    let bootstrap = &addresses[0];
    let serving = (connected.iter().zip(listeners))
        .map(|(gateway, listener)| gateway.serve(listener).boxed_local());
    let runs = async {
        for (name, command) in &clients {
            run(name, command, bootstrap).await;
        }
    };
    tokio::select! {
        (stopped, index, _) = select_all(serving) => {
            panic!("gateway {index} stopped: {stopped:?}");
        }
        () = runs => {}
    }
    for gateway in connected {
        gateway.shutdown().await.unwrap();
    }
    brokers.shutdown().await;
}

/// Run the Go fault driver against the gateways at `addresses`: stop the
/// broker beside the gateway it names, and check it passed.
async fn drive_chaos(go: &str, addresses: &[String], brokers: &mut Cluster) {
    let mut driver = Command::new(go)
        .args(["group-chaos", &addresses[0], TOPIC, COUNT])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = driver.stdin.take().unwrap();
    let mut stderr = driver.stderr.take().unwrap();
    let errors = tokio::spawn(async move {
        let mut text = String::new();
        stderr.read_to_string(&mut text).await.unwrap();
        text
    });
    let mut lines = BufReader::new(driver.stdout.take().unwrap()).lines();
    let mut last = String::new();
    while let Some(line) = lines.next_line().await.unwrap() {
        if let Some(address) = line.strip_prefix("takeover ") {
            let index = (addresses.iter().position(|known| known == address))
                .unwrap_or_else(|| panic!("no gateway at {address}"));
            brokers.stop(index).await;
            stdin.write_all(b"stopped\n").await.unwrap();
        } else {
            last = line;
        }
    }
    let status = driver.wait().await.unwrap();
    let errors = errors.await.unwrap();
    assert!(
        status.success() && last.starts_with("ok "),
        "group-chaos failed ({status}):\n{last}\n{errors}"
    );
    eprintln!("{last}");
}

/// The Go driver's fault run against three brokers: it kills one of two
/// group members, then has the broker beside the group's coordinator
/// stopped, and checks every record is read.
async fn group_chaos() {
    let go = std::env::var("OZZY_TEST_KAFKA_GO").expect("OZZY_TEST_KAFKA_GO is unset");
    let network = ozzy_sim::broker::network::cluster_configured;
    let mode = DeploymentMode::Three;
    let mut brokers = network(mode, "tcp", 256 * 1024 * 1024, None, declare_groups).await;
    let (connected, listeners, addresses) = connect(&brokers).await;
    let serving = (connected.iter().zip(listeners))
        .map(|(gateway, listener)| gateway.serve(listener).boxed_local());
    let chaos = drive_chaos(&go, &addresses, &mut brokers);
    tokio::select! {
        (stopped, index, _) = select_all(serving) => {
            panic!("gateway {index} stopped: {stopped:?}");
        }
        finished = tokio::time::timeout(CLIENT_WAIT, chaos) => {
            finished.expect("group-chaos did not finish");
        }
    }
    for gateway in connected {
        gateway.shutdown().await.unwrap();
    }
    brokers.shutdown().await;
}

mod tests {
    use super::*;
    // The extended profile runs `stress` modules.
    mod stress {
        use super::*;

        #[tokio::test(flavor = "current_thread")]
        async fn every_client_produces_and_reads_through_a_single_broker() {
            every_client(DeploymentMode::Single).await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn every_client_follows_partition_leaders_across_three_gateways() {
            every_client(DeploymentMode::Three).await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn a_group_reads_on_through_a_killed_member_and_a_coordinator_takeover() {
            group_chaos().await;
        }
    }
}
