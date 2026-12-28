//! Three TCP broker processes with keys: brokers prove themselves to each
//! other, and a client gets in with a known key alone.

use super::{
    cluster::{Cluster, Processes},
    topics::{expected, read_count, ready, write_labeled},
};
use ozzy::admin::{Address, Admin};
use ozzy_proto::{
    access::{Principal, PublicKey},
    admin::{Reply, Request},
};
use ozzy_runtime::{
    SecretKey,
    replicated::{BrokerLinkError, BrokerLinks, SdkClock, WriterRuntime},
};
use std::time::Duration;

impl Cluster {
    fn broker_key(&self, index: usize) -> PublicKey {
        self.checked(index)
            .local_broker()
            .unwrap()
            .public_key
            .unwrap()
    }

    fn tcp_admin_endpoint(&self, index: usize) -> String {
        let checked = self.checked(index);
        let endpoint = checked.local_broker().unwrap().endpoints.admin.clone();
        endpoint
            .filter(|endpoint| endpoint.starts_with("tcp://"))
            .unwrap()
    }

    /// Ask broker `index` with `key`, which has to belong to somebody.
    async fn ask_with(&self, index: usize, key: &SecretKey, request: Request) -> Reply {
        let context = ozzy::Context::new();
        let address = Address {
            endpoint: self.tcp_admin_endpoint(index),
            keys: Some((key.clone(), self.broker_key(index))),
        };
        let admin = Admin::connect(&context, address).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let reply = admin.ask(&request, deadline).await.unwrap();
        admin.close().await;
        reply
    }

    /// Links to every broker with `key`, which expect `brokers` there.
    async fn links_with(
        &self,
        runtime: &WriterRuntime,
        key: &SecretKey,
        brokers: impl Fn(usize) -> PublicKey,
    ) -> BrokerLinks {
        let limits = ozzy_sim::client::DATA_LIMITS;
        let checked = self.checked(0);
        let mut config = ozzy_sim::client::links_config(&checked, 8, SdkClock::default(), limits);
        config.local = key.public().fresh_node_id();
        config.key = Some(key.clone());
        config.request_timeout = Duration::from_secs(2);
        for (index, broker) in config.brokers.iter_mut().enumerate() {
            broker.public_key = Some(brokers(index));
        }
        BrokerLinks::connect(runtime, config).await.unwrap()
    }

    /// Replace the rights of the one principal and wait for every broker.
    async fn grant(&self, admin: &SecretKey, key: &SecretKey, replaces: Option<u64>) -> u64 {
        let principal = Principal {
            name: "billing".into(),
            keys: vec![key.public()],
            read: vec!["orders".parse().unwrap()],
            write: vec!["orders".parse().unwrap()],
            ..Principal::default()
        };
        let request = Request::SetPrincipal {
            principal: principal.clone(),
            replaces,
        };
        let reply = self.ask_with(0, admin, request).await;
        assert_eq!(reply, Reply::PrincipalSet);
        let mut version = 0;
        for index in 0..3 {
            version = loop {
                let rows = match self.ask_with(index, admin, Request::Principals).await {
                    Reply::Principals(rows) => rows,
                    // One that just restarted has no link yet.
                    Reply::Refused(error) if error.message.contains("reaches no other") => {
                        Vec::new()
                    }
                    reply => panic!("no principals: {reply:?}"),
                };
                match rows.iter().find(|row| row.principal == principal) {
                    Some(row) => break row.version,
                    None => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            };
        }
        version
    }
}

/// `links` reach no broker: none finishes the handshake.
async fn shut_out(processes: &mut Processes, links: BrokerLinks) {
    let asked = links.topic("orders");
    let asked = processes.observe("ask without a known key", asked).await;
    assert!(matches!(asked, Err(BrokerLinkError::Timeout)), "{asked:?}");
    links.shutdown().await.unwrap();
}

pub(super) async fn brokers_with_keys_serve_known_keys_alone() {
    let [admin, client, stranger] = [(); 3].map(|()| SecretKey::generate());
    let cluster = Cluster::with_keys(&admin);
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    let runtime = WriterRuntime::new().unwrap();
    let granted = cluster.grant(&admin, &client, None);
    let version = processes.observe("grant rights", granted).await;

    let known = |index| cluster.broker_key(index);
    let links = cluster.links_with(&runtime, &client, known).await;
    let written = write_labeled(&links, "orders", "first");
    processes.observe("write with a key", written).await;
    let read = read_count(&links, "orders", expected("first").len());
    assert_eq!(
        processes.observe("read with a key", read).await,
        expected("first")
    );

    // A key nobody knows, and brokers that are not who the client expects.
    let unknown = cluster.links_with(&runtime, &stranger, known).await;
    shut_out(&mut processes, unknown).await;
    let whose = "no broker, admin, or principal has that key";
    let from = "refused a connection from 127.0.0.1 with key";
    let refused = format!("{from} {}: {whose}\n", stranger.public());
    for index in 0..3 {
        processes.logged(index, &refused).await;
    }
    let misled = cluster
        .links_with(&runtime, &client, |_| stranger.public())
        .await;
    shut_out(&mut processes, misled).await;

    // A restarted broker proves itself again, and replicates.
    processes.stop(1, "KILL").await;
    processes.restart(&cluster, 1, 1);
    processes.ready(1).await;
    processes.stop(2, "TERM").await;
    let written = write_labeled(&links, "orders", "second");
    processes.observe("write by the new quorum", written).await;
    processes.restart(&cluster, 2, 1);
    processes.ready(2).await;

    // Without its key in the policy, the client is out for good.
    let revoked = cluster.grant(&admin, &stranger, Some(version));
    processes.observe("replace the key", revoked).await;
    let late = cluster.links_with(&runtime, &client, known).await;
    shut_out(&mut processes, late).await;
    let mut wanted = [expected("first"), expected("second")].concat();
    wanted.sort();
    let enrolled = cluster.links_with(&runtime, &stranger, known).await;
    let read = read_count(&enrolled, "orders", wanted.len());
    assert_eq!(
        processes.observe("read with the new key", read).await,
        wanted
    );
    enrolled.shutdown().await.unwrap();
    links.shutdown().await.unwrap();
    processes.shutdown().await;
}

pub(super) fn serve_needs_the_key_the_deployment_names() {
    let cluster = Cluster::with_keys(&SecretKey::generate());
    cluster.provision();
    let refused = |arguments: &[&std::ffi::OsStr], reason: &str| {
        let output = cluster
            .command(0, "serve")
            .args(arguments)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{arguments:?}");
        assert!(error.contains(reason), "{reason}: {error}");
    };
    let (key, trusted) = ("--key".as_ref(), "--trusted-transport".as_ref());
    let [own, other] = [0, 1].map(|index| cluster.key_file(index));
    refused(&[trusted], "needs its secret key");
    refused(&[key, other.as_os_str()], "but the deployment names");
    refused(&[key, own.as_os_str(), trusted], "cannot be used with");
    refused(&[key, "missing.key".as_ref()], "missing.key");
    let trusting = Cluster::new();
    trusting.provision();
    let output = trusting.command(0, "serve").arg("--key").arg(&own).output();
    let error = String::from_utf8(output.unwrap().stderr).unwrap();
    assert!(error.contains("names no public keys"), "{error}");
}
