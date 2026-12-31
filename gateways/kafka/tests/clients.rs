//! Real Kafka clients against gateways beside real brokers over TCP, on
//! memory storage: franz-go, Sarama, kafka-python, librdkafka (through
//! confluent-kafka), and the Java client. Each produces checked records
//! with every codec it is given, then reads every partition back from its
//! start without a consumer group. Then two members of a consumer group
//! read them in turn: the second resumes where the first committed, and
//! admin clients delete the group. Last, each has transactions: aborted,
//! committed with offsets, and fenced by a second producer. One run signs every client in over TLS,
//! with each mechanism between them. A fault run kills a group member and
//! stops the broker beside the group's coordinator.
//! `scripts/check-kafka.sh` builds the clients and runs this target.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use futures::{FutureExt, future::select_all};
use ozzy::{
    SecretKey,
    admin::{Admin, Password, Principal, Reply, Request},
    client::{Compression, Target},
    deployment::admin_address,
};
use ozzy_config::DeploymentMode;
use ozzy_kafka::{Settings, catalog::Class, configs, declared::Declared, gateway::Gateway};
use ozzy_kafka::{groups, tls::Files, transactions};
use ozzy_sim::broker::{Cluster, network};
use std::{num::NonZeroUsize, path::Path, process::Stdio, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio::{net::TcpListener, process::Command};

/// The test deployment's topic.
const TOPIC: &str = "orders";

/// Records each client produces per codec.
const COUNT: &str = "2000";

/// Codecs each client produces with, in turn.
const CODECS: &str = "none,gzip,snappy,lz4,zstd";

/// Longest one client may run. Each stops itself after 120 s.
const CLIENT_WAIT: Duration = Duration::from_secs(150);

/// Connection workers of each gateway: more than one, so a client's
/// connections land on several and their group requests cross threads.
const WORKERS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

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

/// The user the clients sign in as, where users do.
const USER: &str = "clients";
const PASSWORD: &str = "correct horse";

/// The gateways' certificate, which the clients trust.
struct User(tempfile::TempDir);

impl User {
    /// A certificate for the loopback address, in files.
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let made = rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).unwrap();
        let user = Self(directory);
        std::fs::write(user.files().cert, made.cert.pem()).unwrap();
        std::fs::write(user.files().key, made.signing_key.serialize_pem()).unwrap();
        user
    }

    fn files(&self) -> Files {
        Files {
            cert: self.0.path().join("cert.pem"),
            key: self.0.path().join("key.pem"),
        }
    }
}

/// Make a principal of the gateways, which hold `gateway`, and one of the
/// user, as the administrator that holds `admin`.
async fn set_principals(brokers: &Cluster, admin: &SecretKey, gateway: &SecretKey) {
    let every = || vec!["*".parse().unwrap()];
    let rights = Principal {
        read: every(),
        write: every(),
        manage: every(),
        observe: true,
        ..Principal::default()
    };
    // Their own topics only by their names.
    let own = || ["*", groups::NAME, transactions::NAME].map(|name| name.parse().unwrap());
    let gateways = Principal {
        name: "gateways".into(),
        keys: vec![gateway.public()],
        read: own().into(),
        write: own().into(),
        gateway: true,
        ..rights.clone()
    };
    // Their topic, those they create, and nothing else: the topics of groups
    // and transactions are the gateways' own.
    let read = [
        TOPIC,
        "franz-*",
        "sarama-*",
        "kafka-python-*",
        "confluent-*",
        "java-*",
    ];
    let user = Principal {
        name: USER.into(),
        password: Some(Box::new(Password::of(PASSWORD).unwrap())),
        read: read.map(|topic| topic.parse().unwrap()).to_vec(),
        groups: vec!["group-*".parse().unwrap()],
        ..rights
    };
    let checked = &brokers.configs[0].0;
    let deployment = checked.deployment.deployment();
    let address = admin_address(deployment, &checked.plan.name, Some(admin)).unwrap();
    let context = ozzy::Context::new();
    let admin = Admin::connect(&context, address.unwrap()).await.unwrap();
    for principal in [gateways, user] {
        let request = Request::SetPrincipal {
            principal,
            replaces: None,
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let reply = admin.ask(&request, deadline).await.unwrap();
        assert_eq!(reply, Reply::PrincipalSet);
    }
    admin.close().await;
}

/// Run one client against the gateway at `bootstrap` and check it passed.
async fn run(name: &str, command: &[String], bootstrap: &str, user: Option<&User>) {
    let mut client = Command::new(&command[0]);
    client
        .args(&command[1..])
        .args([bootstrap, TOPIC, COUNT, CODECS])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    if let Some(user) = user {
        client
            .env("OZZY_TEST_KAFKA_USER", USER)
            .env("OZZY_TEST_KAFKA_PASSWORD", PASSWORD)
            .env("OZZY_TEST_KAFKA_CA", user.files().cert);
    }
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

/// The gateways' own topics, shaped like the test topic and retained by bytes
/// only, and room for topics the clients create through admin endpoints. The
/// gateways have OMQ contexts of their own, so the endpoints are IPC.
fn declare_own(deployment: &mut ozzy_config::Deployment) {
    let declared = &deployment.topics[TOPIC];
    deployment.runtime_topics = Some(ozzy_config::TopicClass {
        max_topics: 4,
        max_partitions: 16,
        segment_bytes: declared.segment_bytes,
        max_append_bytes: declared.max_append_bytes,
        deduplication: None,
    });
    let namespace = uuid::Uuid::now_v7();
    for (name, broker) in &mut deployment.brokers {
        broker.endpoints.admin = Some(format!("ipc://@ozzy-kafka-clients-{namespace}-{name}"));
    }
    let mut kept = deployment.topics[TOPIC].clone();
    kept.retention = ozzy_config::TopicRetention {
        max_age_secs: None,
        max_bytes: Some(8 * kept.segment_bytes),
    };
    for name in [groups::NAME, transactions::NAME] {
        deployment.topics.insert(name.to_owned(), kept.clone());
    }
}

/// [`declare_own`], and the fault driver's `orders-steady`: the test
/// topic with deduplication, so that an idempotent producer's retries are
/// stored once.
fn declare_deduplicated(deployment: &mut ozzy_config::Deployment) {
    declare_own(deployment);
    let mut steady = deployment.topics[TOPIC].clone();
    steady.deduplication = Some(ozzy_config::TopicDeduplication {
        window_millis: 30_000,
        max_entries: 4096,
        max_bytes: 16 * 1024 * 1024,
    });
    deployment.topics.insert(format!("{TOPIC}-steady"), steady);
}

/// The settings of one gateway beside each broker, with the listener it
/// serves; the first gateway's address bootstraps the clients.
async fn configure(
    brokers: &Cluster,
    key: Option<&SecretKey>,
    user: Option<&User>,
) -> (Vec<Settings>, Vec<TcpListener>) {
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
    let mut settings = Vec::new();
    let created = deployment.runtime_topics;
    let dedup = created.and_then(|class| class.deduplication);
    let dedup = dedup.map(|dedup| [dedup.window_millis, dedup.max_entries, dedup.max_bytes]);
    let segment_bytes = created.map_or(0, |class| class.segment_bytes);
    let class = Class::new(brokers.configs.len(), segment_bytes, dedup);
    let copies = class.copies;
    for (index, (node, listen)) in gateways.iter().enumerate() {
        let name = &brokers.configs[index].0.plan.name;
        settings.push(Settings {
            node: *node,
            listen: listen.clone(),
            gateways: gateways.clone(),
            target: Target {
                brokers: checked.broker_addresses().unwrap(),
                key: key.cloned(),
            },
            cluster: "kafka-clients".to_owned(),
            topics: vec![(TOPIC.to_owned(), {
                let declared = &deployment.topics[TOPIC];
                configs::Topic {
                    segment_bytes: declared.segment_bytes,
                    retention_secs: declared.retention.max_age_secs,
                    retention_bytes: declared.retention.max_bytes,
                    copies,
                    created: false,
                }
            })],
            // Routes of the gateways' own topics and of created topics too.
            partitions: (deployment.topics.values())
                .map(|topic| topic.partitions as usize)
                .sum::<usize>()
                + (deployment.runtime_topics.as_ref()).map_or(0, |class| class.max_partitions),
            groups: Some(Declared::from(&deployment.topics[groups::NAME])),
            transactions: Some(Declared::from(&deployment.topics[transactions::NAME])),
            admin: admin_address(deployment, name, key).unwrap(),
            class,
            users: user.map(User::files),
        });
    }
    (settings, listeners)
}

/// [`configure`]'s gateways, connected, with their addresses.
async fn connect(
    brokers: &Cluster,
    key: Option<&SecretKey>,
    user: Option<&User>,
) -> (Vec<Gateway>, Vec<TcpListener>, Vec<String>) {
    let (settings, listeners) = configure(brokers, key, user).await;
    let mut connected = Vec::new();
    for one in &settings {
        connected.push(
            Gateway::connect(one, Compression::Lz4, WORKERS)
                .await
                .unwrap(),
        );
    }
    let addresses = settings.into_iter().map(|one| one.listen).collect();
    (connected, listeners, addresses)
}

/// Serve the gateway of `settings` on `listener`, and restart it for each
/// sender `restarts` gives, as its process would restart: its state goes,
/// and the sender is told once the new one serves. Stops once `restarts`
/// closes.
async fn serve_restarting(
    settings: &Settings,
    mut listener: TcpListener,
    restarts: &mut mpsc::Receiver<oneshot::Sender<()>>,
) {
    let mut gateway = Gateway::connect(settings, Compression::Lz4, WORKERS)
        .await
        .unwrap();
    loop {
        let restarted = tokio::select! {
            stopped = gateway.serve(listener) => panic!("the gateway stopped: {stopped:?}"),
            restarted = restarts.recv() => restarted,
        };
        gateway.shutdown().await.unwrap();
        let Some(restarted) = restarted else {
            return;
        };
        listener = TcpListener::bind(&settings.listen).await.unwrap();
        gateway = Gateway::connect(settings, Compression::Lz4, WORKERS)
            .await
            .unwrap();
        let _ = restarted.send(());
    }
}

/// Who the gateways are to the brokers, and the clients to the gateways.
enum Trust {
    /// Everybody is trusted.
    Everybody,
    /// Brokers and gateways prove their keys to each other.
    Keys,
    /// The clients sign in over TLS too.
    Users,
}

/// One gateway beside each broker of a `mode` deployment; every client in
/// turn bootstraps from the first.
async fn every_client(mode: DeploymentMode, trust: Trust) {
    const BYTES: usize = 256 * 1024 * 1024;
    let clients = clients();
    let admin = SecretKey::generate();
    let user = matches!(trust, Trust::Users).then(User::new);
    let (brokers, key) = if matches!(trust, Trust::Everybody) {
        let network = network::cluster_configured(mode, "tcp", BYTES, None, declare_own);
        (network.await, None)
    } else {
        let network = network::cluster_keyed(mode, BYTES, admin.public(), declare_own);
        (network.await, Some(admin.clone()))
    };
    let key = match &user {
        Some(_) => {
            let gateway = SecretKey::generate();
            set_principals(&brokers, &admin, &gateway).await;
            Some(gateway)
        }
        None => key,
    };
    let (connected, listeners, addresses) = connect(&brokers, key.as_ref(), user.as_ref()).await;
    let bootstrap = &addresses[0];
    let serving = (connected.iter().zip(listeners))
        .map(|(gateway, listener)| gateway.serve(listener).boxed_local());
    let runs = async {
        for (name, command) in &clients {
            run(name, command, bootstrap, user.as_ref()).await;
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

/// Run the Go fault driver against the gateways at `addresses` in `mode`,
/// `move` or `restart`: `takeover` stops the broker beside the gateway it
/// names, or restarts that gateway. Check it passed.
async fn drive_chaos(
    go: &str,
    addresses: &[String],
    mode: &str,
    mut takeover: impl AsyncFnMut(usize),
) {
    let mut driver = Command::new(go)
        .args(["group-chaos", &addresses[0], TOPIC, COUNT, mode])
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
            takeover(index).await;
            stdin.write_all(b"done\n").await.unwrap();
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
    let network = network::cluster_configured;
    let mode = DeploymentMode::Three;
    let mut brokers = network(mode, "tcp", 256 * 1024 * 1024, None, declare_deduplicated).await;
    let (connected, listeners, addresses) = connect(&brokers, None, None).await;
    let serving = (connected.iter().zip(listeners))
        .map(|(gateway, listener)| gateway.serve(listener).boxed_local());
    let stop = async |index| {
        brokers.stop(index).await;
    };
    let chaos = drive_chaos(&go, &addresses, "move", stop);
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

/// The Go driver's fault run against one broker: it kills one of two group
/// members, then has the gateway restarted, which loads the group again,
/// and checks every record is read.
async fn group_restart() {
    let go = std::env::var("OZZY_TEST_KAFKA_GO").expect("OZZY_TEST_KAFKA_GO is unset");
    let network = network::cluster_configured;
    let mode = DeploymentMode::Single;
    let brokers = network(mode, "tcp", 256 * 1024 * 1024, None, declare_deduplicated).await;
    let (settings, mut listeners) = configure(&brokers, None, None).await;
    let addresses: Vec<String> = settings.iter().map(|one| one.listen.clone()).collect();
    let (restart, mut restarts) = mpsc::channel(1);
    let serving = serve_restarting(&settings[0], listeners.remove(0), &mut restarts);
    let chaos = async move {
        let takeover = async |_| {
            let (done, restarted) = oneshot::channel();
            restart.send(done).await.unwrap();
            restarted.await.unwrap();
        };
        let finished = tokio::time::timeout(
            CLIENT_WAIT,
            drive_chaos(&go, &addresses, "restart", takeover),
        );
        let finished = finished.await;
        drop(restart);
        finished
    };
    let ((), finished) = tokio::join!(serving, chaos);
    finished.expect("group-chaos did not finish");
    brokers.shutdown().await;
}

mod tests {
    use super::*;
    // The extended profile runs `stress` modules.
    mod stress {
        use super::*;

        #[tokio::test(flavor = "current_thread")]
        async fn every_client_produces_and_reads_through_a_single_broker() {
            every_client(DeploymentMode::Single, Trust::Everybody).await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn every_client_follows_partition_leaders_across_three_gateways() {
            every_client(DeploymentMode::Three, Trust::Everybody).await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn every_client_reaches_brokers_that_need_the_gateways_key() {
            every_client(DeploymentMode::Three, Trust::Keys).await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn every_client_signs_in_over_tls() {
            every_client(DeploymentMode::Three, Trust::Users).await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn a_group_reads_on_through_a_killed_member_and_a_coordinator_takeover() {
            group_chaos().await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn a_group_reads_on_through_a_killed_member_and_a_gateway_restart() {
            group_restart().await;
        }
    }
}
