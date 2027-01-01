//! One persisted TCP deployment. Every broker process uses its own volume/shards.

use super::{Client, fixture};
use crate::admin_client::AdminClient;
use crate::command;
use ozzy_broker::{CheckedConfig, check_config, host_resources, load_deployment};
use ozzy_proto::admin::{Reply, Request};
use ozzy_runtime::SecretKey;
use std::{
    collections::BTreeMap, fmt::Write, fs, future::Future, net::TcpListener, path::PathBuf,
    process::Command, time::Duration,
};

pub(super) struct Cluster {
    directory: tempfile::TempDir,
    config: PathBuf,
    shared: PathBuf,
    local: [PathBuf; 3],
    roots: [PathBuf; 3],
    cpus: Option<[u32; 3]>,
    /// The `ozzy` program to run from now on, if not the one of this tree.
    pub(super) program: Option<PathBuf>,
    /// The brokers' secret keys, each also in a file.
    keys: Option<[SecretKey; 3]>,
}

/// A free loopback endpoint that `config` does not use yet.
fn unused_endpoint(config: &str) -> String {
    loop {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
        if !config.contains(&format!("\"{endpoint}\"")) {
            return endpoint;
        }
    }
}

impl Cluster {
    /// Every broker has a key and a TCP admin endpoint, and `admin`
    /// administers.
    pub(super) fn with_keys(admin: &SecretKey) -> Self {
        let mut cluster = Self::new();
        let mut source = fs::read_to_string(&cluster.config).unwrap();
        let keys: [_; 3] = std::array::from_fn(|index| {
            let key = SecretKey::generate();
            key.create(&cluster.key_file(index)).unwrap();
            let table = format!("[brokers.broker-{index}.endpoints]\n");
            let keyed = format!(
                "[brokers.broker-{index}]\npublic_key = \"{}\"\n{table}",
                key.public()
            );
            assert!(source.contains(&table));
            source = source.replace(&table, &keyed);
            let ipc = cluster.admin_endpoint(index);
            source = source.replace(&ipc, &unused_endpoint(&source));
            key
        });
        write!(source, "[admins.ops]\nkeys = [\"{}\"]\n", admin.public()).unwrap();
        fs::write(&cluster.config, source).unwrap();
        cluster.keys = Some(keys);
        cluster
    }

    pub(super) fn local_identity(&self, index: usize) -> &std::path::Path {
        &self.local[index]
    }

    /// The device root of broker `index`.
    pub(super) fn root(&self, index: usize) -> &std::path::Path {
        &self.roots[index]
    }

    pub(super) fn key_file(&self, index: usize) -> PathBuf {
        self.directory.path().join(format!("broker-{index}.key"))
    }

    /// Where broker `index` serves its admin endpoint.
    pub(super) fn admin_endpoint(&self, index: usize) -> String {
        format!("{}-{index}", admin_prefix(&self.directory))
    }

    pub(super) fn pin_brokers(mut self) -> Self {
        let available: Vec<_> = host_resources().unwrap().cpus.into_keys().collect();
        self.cpus = Some(std::array::from_fn(|index| {
            available[index % available.len()]
        }));
        self
    }

    pub(super) fn retained() -> Self {
        let cluster = Self::new_with_shards(true, "tcp");
        let source = fs::read_to_string(&cluster.config).unwrap();
        fs::write(
            &cluster.config,
            source.replace(
                "max_append_bytes = 65536\n",
                "max_append_bytes = 65536\n[topics.orders.retention]\nmax_bytes = 2097152\n",
            ),
        )
        .unwrap();
        cluster
    }

    pub(super) fn new() -> Self {
        Self::new_with_shards(false, "tcp")
    }

    /// With room for two topics created at run time.
    pub(super) fn with_runtime_topics() -> Self {
        let cluster = Self::new();
        let source = fs::read_to_string(&cluster.config).unwrap();
        let class = "[runtime_topics]\nmax_topics = 2\nmax_partitions = 4\n\
                     segment_bytes = 1048576\nmax_append_bytes = 65536\n";
        fs::write(&cluster.config, format!("{source}{class}")).unwrap();
        cluster
    }

    /// The last shard of broker 2 has a device of its own, at
    /// [`Self::second_root`].
    pub(super) fn with_second_device(self) -> Self {
        let source = fs::read_to_string(&self.config).unwrap();
        let shard = "[[brokers.broker-2.topology.shards]]\nid = 14\ndevice = ";
        let (before, after) = source.split_once(&format!("{shard}\"ssd\"\n")).unwrap();
        let root = self.second_root();
        let device = format!(
            "{shard}\"ssd2\"\n[brokers.broker-2.devices.ssd2]\nroot = \"{}\"\n\
             controller = \"ssd2\"\n[brokers.broker-2.devices.ssd2.workers]\n\
             backend = \"pool\"\nwrite_threads = 1\n",
            root.display()
        );
        fs::write(&self.config, format!("{before}{device}{after}")).unwrap();
        fs::create_dir(root).unwrap();
        self
    }

    pub(super) fn second_root(&self) -> PathBuf {
        self.directory.path().join("broker-2-spare")
    }

    /// Every broker also binds abstract `ipc://` endpoints for clients on
    /// its host.
    pub(super) fn with_local_endpoints() -> Self {
        let cluster = Self::new();
        let name = cluster.directory.path().file_name().unwrap();
        let mut source = fs::read_to_string(&cluster.config).unwrap();
        for index in 0..3 {
            let prefix = format!("ipc://@ozzy-test-local{}-{index}", name.to_string_lossy());
            write!(
                source,
                "[brokers.broker-{index}.endpoints.local]\n\
                 peer = \"{prefix}-peer\"\n\
                 data_peer = \"{prefix}-data\"\n\
                 reader_pub = \"{prefix}-readers\"\n"
            )
            .unwrap();
        }
        fs::write(&cluster.config, source).unwrap();
        cluster
    }

    /// Every endpoint uses `lz4+tcp://`, including broker-to-broker links.
    #[cfg(feature = "lz4-transport")]
    pub(super) fn lz4() -> Self {
        Self::new_with_shards(false, "lz4+tcp")
    }

    /// Every endpoint uses `zstd+tcp://`, including broker-to-broker links.
    #[cfg(feature = "zstd-transport")]
    pub(super) fn zstd() -> Self {
        Self::new_with_shards(false, "zstd+tcp")
    }

    fn new_with_shards(single_shard: bool, scheme: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("deployment.toml");
        // Reserve all endpoints together, then persist explicit ports for every restart.
        let sockets: [TcpListener; 15] =
            std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
        let roots = std::array::from_fn(|index| directory.path().join(format!("broker-{index}")));
        let admin = admin_prefix(&directory);
        let mut source = String::from(
            "[cluster]\nmode = \"three\"\n\
             [topics.orders]\npartitions = 4\n\
             segment_bytes = 1048576\nmax_append_bytes = 65536\n",
        );
        for index in 0..3 {
            let port = |slot: usize| sockets[index * 5 + slot].local_addr().unwrap().port();
            let [peer, readers, followers, data, brokers] = [0, 1, 2, 3, 4].map(port);
            let root = roots[index].display();
            write!(
                source,
                "[brokers.broker-{index}.endpoints]\n\
                 peer = \"{scheme}://127.0.0.1:{peer}\"\n\
                 data_peer = \"{scheme}://127.0.0.1:{data}\"\n\
                 reader_pub = \"{scheme}://127.0.0.1:{readers}\"\n\
                 broker_peer = \"{scheme}://127.0.0.1:{brokers}\"\n\
                 follower_pub = \"{scheme}://127.0.0.1:{followers}\"\n\
                 admin = \"{admin}-{index}\"\n\
                 [brokers.broker-{index}.devices.ssd]\nroot = \"{root}\"\n\
                 controller = \"ssd\"\n\
                 [brokers.broker-{index}.devices.ssd.workers]\n\
                 backend = \"pool\"\nwrite_threads = 1\n"
            )
            .unwrap();
            for shard in 0..=if single_shard { 0 } else { index } {
                write!(
                    source,
                    "[[brokers.broker-{index}.topology.shards]]\n\
                     id = {}\ndevice = \"ssd\"\n",
                    shard * 7
                )
                .unwrap();
            }
        }
        fs::write(&config, source).unwrap();
        Self {
            shared: directory.path().join("shared.identity"),
            local: std::array::from_fn(|index| {
                directory.path().join(format!("broker-{index}.identity"))
            }),
            directory,
            config,
            roots,
            cpus: None,
            program: None,
            keys: None,
        }
    }

    pub(super) fn command(&self, index: usize, operation: &str) -> Command {
        let mut command = self.program();
        command
            .arg(operation)
            .arg("--broker")
            .arg(format!("broker-{index}"))
            .arg("--identity")
            .arg(&self.shared)
            .arg("--local-identity")
            .arg(&self.local[index]);
        command
    }

    fn program(&self) -> Command {
        let Some(program) = &self.program else {
            return command(&self.config);
        };
        let mut command = Command::new(program);
        command.arg("--config").arg(&self.config);
        command
    }

    pub(super) fn provision(&self) {
        fixture::success(
            self.program()
                .arg("init")
                .arg("--identity")
                .arg(&self.shared),
        );
        for (index, root) in self.roots.iter().enumerate() {
            fixture::success(&mut self.command(index, "init-broker"));
            fs::create_dir(root).unwrap();
            fixture::success(&mut self.command(index, "init-volumes"));
            fixture::success(&mut self.command(index, "format"));
        }
    }

    /// Ask broker `index` over its abstract-namespace IPC admin endpoint.
    pub(super) async fn admin(&self, index: usize, request: Request) -> Reply {
        let context = omq_tokio::Context::new();
        let mut client = AdminClient::connect(&context, &self.admin_endpoint(index)).await;
        let reply = client.ask(request).await;
        client.close().await;
        reply
    }

    /// Wait until each running broker in `brokers` reports a leader for every
    /// partition and all agree.
    pub(super) async fn agreed_leaders(&self, brokers: &[usize]) {
        loop {
            let mut views = Vec::new();
            for &index in brokers {
                let Reply::Partitions(partitions) = self.admin(index, Request::Partitions).await
                else {
                    panic!("partitions reply expected");
                };
                assert_eq!(partitions.missing_shards, 0);
                assert_eq!(partitions.rows.len(), 4);
                views.push(
                    partitions
                        .rows
                        .iter()
                        .map(|row| (row.group, row.leader))
                        .collect::<BTreeMap<_, _>>(),
                );
            }
            if views
                .iter()
                .all(|view| view == &views[0] && view.values().all(Option::is_some))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub(super) fn checked(&self, index: usize) -> CheckedConfig {
        check_config(
            load_deployment(&self.config).unwrap(),
            &self.shared,
            &format!("broker-{index}"),
            &host_resources().unwrap(),
        )
        .unwrap()
    }

    pub(super) fn partition(&self, index: usize, number: u32) -> PathBuf {
        self.checked(index)
            .plan
            .partitions
            .into_iter()
            .find(|plan| plan.topic == "orders" && plan.partition == number)
            .unwrap()
            .directory
    }

    pub(super) fn serve(&self, index: usize) -> Command {
        let mut command = self.command(index, "serve");
        match &self.keys {
            Some(_) => command.arg("--key").arg(self.key_file(index)),
            None => command.arg("--trusted-transport"),
        };
        command
    }

    pub(super) fn recover(&self, index: usize, selections: &[&str]) -> Command {
        let mut command = self.command(index, "recover");
        command.arg("--trusted-transport").args(selections);
        command
    }

    fn start_one(&self, index: usize, round: usize, selections: &[&str]) -> fixture::Running {
        let mut command = if selections.is_empty() {
            self.serve(index)
        } else {
            self.recover(index, selections)
        };
        if let Some(cpus) = self.cpus {
            let mut pinned = Command::new("taskset");
            pinned
                .args(["-c", &cpus[index].to_string()])
                .arg(command.get_program())
                .args(command.get_args());
            command = pinned;
        }
        fixture::Running::spawn(
            command,
            self.directory
                .path()
                .join(format!("broker-{index}-round-{round}.log")),
            None,
        )
    }

    pub(super) fn start(&self) -> Processes {
        Processes {
            brokers: std::array::from_fn(|index| Some(self.start_one(index, 0, &[]))),
        }
    }
}

#[derive(Default)]
pub(super) struct Processes {
    brokers: [Option<fixture::Running>; 3],
}

impl Processes {
    pub(super) fn signal(&mut self, index: usize, signal: &str) {
        self.brokers[index].as_mut().unwrap().signal(signal);
    }

    /// Wait until broker `index` wrote `message` since it was started.
    pub(super) async fn logged(&mut self, index: usize, message: &str) {
        let broker = self.brokers[index].as_ref().unwrap();
        let wait = async {
            while !broker.log().contains(message) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let logged = tokio::time::timeout(Duration::from_secs(10), wait).await;
        logged.unwrap_or_else(|_| panic!("no {message:?} from broker {index}: {}", broker.log()));
    }

    pub(super) async fn stop(&mut self, index: usize, signal: &str) {
        let mut broker = self.brokers[index].take().expect("broker is running");
        broker.signal(signal);
        broker.exited(signal == "KILL").await;
    }

    pub(super) fn restart(&mut self, fixture: &Cluster, index: usize, round: usize) {
        self.restart_recovering(fixture, index, round, &[]);
    }

    pub(super) fn restart_recovering(
        &mut self,
        fixture: &Cluster,
        index: usize,
        round: usize,
        selections: &[&str],
    ) {
        assert!(self.brokers[index].is_none());
        self.brokers[index] = Some(fixture.start_one(index, round, selections));
    }

    pub(super) async fn ready(&mut self, index: usize) {
        self.brokers[index].as_mut().unwrap().ready().await;
    }

    pub(super) async fn observe<T>(&mut self, stage: &str, future: impl Future<Output = T>) -> T {
        let mut brokers = self
            .brokers
            .iter_mut()
            .filter_map(Option::as_mut)
            .collect::<Vec<_>>();
        fixture::observe(&mut brokers, stage, future).await
    }

    pub(super) async fn shutdown(&mut self) {
        for index in 0..3 {
            if self.brokers[index].is_some() {
                self.stop(index, "TERM").await;
            }
        }
    }
}

pub(super) async fn orderly_restart() {
    orderly_restart_in(Cluster::new()).await;
}

pub(super) async fn orderly_restart_in(cluster: Cluster) {
    cluster.provision();
    let checked = cluster.checked(0);
    let first_id = ozzy_proto::NodeId::from_bytes(*checked.identity.brokers["broker-0"].as_bytes());
    let mut processes = cluster.start();
    let mut client = processes
        .observe("open cluster SDK", Client::open(&checked))
        .await;
    assert_eq!(
        client.links.socket_count(),
        5,
        "two PEER and three SUB sockets"
    );
    let pending = client.queue(0).await;
    processes
        .observe("confirm initial records", client.confirm(pending))
        .await;
    processes
        .observe("replay initial records", client.replay())
        .await;
    processes
        .observe(
            "agree on leaders over IPC admin",
            cluster.agreed_leaders(&[0, 1, 2]),
        )
        .await;
    let initial_session = client.links.session(first_id).unwrap();

    processes.stop(0, "TERM").await;
    let pending = client.queue(1).await;
    processes
        .observe("confirm with two brokers", client.confirm(pending))
        .await;
    processes.restart(&cluster, 0, 1);
    processes.stop(1, "INT").await;
    let pending = client.queue(2).await;
    processes
        .observe(
            "confirmation needs restarted broker",
            client.confirm(pending),
        )
        .await;
    assert_ne!(client.links.session(first_id), Some(initial_session));
    assert_eq!(client.links.socket_count(), 5);
    processes
        .observe("replay all exact records", client.replay())
        .await;
    processes.observe("close cluster SDK", client.close()).await;
    // The restarted broker binds its abstract admin name again.
    let reply = processes
        .observe(
            "restarted admin endpoint",
            cluster.admin(0, Request::Broker),
        )
        .await;
    assert!(matches!(reply, Reply::Broker(broker) if broker.name == "broker-0"));
    processes.shutdown().await;
}

/// Abstract-namespace admin endpoint prefix, unique per fixture directory.
fn admin_prefix(directory: &tempfile::TempDir) -> String {
    let name = directory.path().file_name().unwrap().to_string_lossy();
    format!("ipc://@ozzy-test-admin{name}")
}
