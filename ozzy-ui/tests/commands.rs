//! `ozzy-admin` commands against real brokers over inproc.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use clap::Parser;
use ozzy::admin::{Admin, PublicKey, Reply, Request};
use ozzy_config::DeploymentMode;
use ozzy_sim::broker::Cluster;
use ozzy_ui::commands::Command;
use std::time::Duration;
use tokio::time::Instant;

#[derive(Parser)]
struct Line {
    #[command(subcommand)]
    command: Command,
}

/// Run the command `line` names, split at spaces.
async fn run(admin: &Admin, line: &str) -> Result<String, String> {
    let words = std::iter::once("ozzy-admin").chain(line.split(' '));
    Line::try_parse_from(words)
        .unwrap()
        .command
        .run(admin)
        .await
}

fn key(byte: u8) -> PublicKey {
    PublicKey::from_bytes([byte; 32]).unwrap()
}

/// One broker with a key and an administrator, as `admin`.
async fn cluster() -> (Cluster, Admin) {
    let endpoint = format!("inproc://ozzy-admin-{}", uuid::Uuid::now_v7());
    let cluster = Cluster::configured(DeploymentMode::Single, None, |config| {
        for broker in config.brokers.values_mut() {
            broker.public_key = Some(key(1));
            broker.endpoints.admin = Some(endpoint.clone());
        }
        let admin = ozzy_config::Admin { keys: vec![key(9)] };
        config.admins.insert("ops".into(), admin);
        config.runtime_topics = Some(ozzy_config::TopicClass {
            max_topics: 2,
            max_partitions: 4,
            segment_bytes: 4 << 20,
            max_append_bytes: 64 << 10,
            deduplication: None,
        });
    });
    let cluster = cluster.await;
    cluster.brokers[0].ready().await.unwrap();
    // Inproc proves no key, so the node ID names it.
    let node = key(9).fresh_node_id();
    let admin = Admin::connect_as(cluster.runtime.context(), &endpoint, node).await;
    let admin = admin.unwrap();
    (cluster, admin)
}

/// The cells of the row that starts with `name`.
fn row(text: &str, name: &str) -> Vec<String> {
    let line = text.lines().find(|line| line.starts_with(name));
    let line = line.unwrap_or_else(|| panic!("no {name}:\n{text}"));
    line.split_whitespace().map(str::to_owned).collect()
}

async fn principals(admin: &Admin) {
    let (old, new) = (key(4), key(5));
    let set = format!("set-principal billing --public-key {old} --read orders --read in.*");
    let set = run(admin, &set).await.unwrap();
    assert_eq!(set, "created principal billing\n");
    let listed = run(admin, "principals").await.unwrap();
    assert_eq!(
        row(&listed, "billing")[1..4],
        [&old.to_string(), "-", "orders,in.*"]
    );
    // Setting it again replaces all it had.
    let set = format!("set-principal billing --public-key {old} --public-key {new} --observe");
    let set = run(admin, &set).await.unwrap();
    assert_eq!(set, "replaced principal billing\n");
    let listed = run(admin, "principals").await.unwrap();
    let expected = ["-", "-", "-", "-", "-", "yes", "-"];
    assert_eq!(row(&listed, "billing")[2..], expected);
    assert!(listed.contains(&new.to_string()));
    let gone = run(admin, "remove-principal billing").await.unwrap();
    assert_eq!(gone, "removed principal billing\n");
    let missing = run(admin, "remove-principal billing").await;
    assert_eq!(missing.unwrap_err(), "no principal billing");
}

/// A password stays until a command changes it or takes it away.
async fn passwords(admin: &Admin) {
    let password = async || {
        let asked = admin.ask(
            &Request::Principals,
            Instant::now() + Duration::from_secs(5),
        );
        let Ok(Reply::Principals(rows)) = asked.await else {
            panic!("no principals");
        };
        let mut rows = rows.into_iter();
        let user = rows.find(|row| row.principal.name == "user").unwrap();
        user.principal.password
    };
    let nobody = run(admin, "set-principal user --read orders").await;
    assert!(nobody.unwrap_err().contains("a key or a password"));
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), "pencil\nnot this\n").unwrap();
    let set = format!(
        "set-principal user --group Readers-* --password-file {}",
        file.path().display()
    );
    run(admin, &set).await.unwrap();
    let first = password().await.unwrap();
    assert!(first.matches("pencil"));
    let listed = run(admin, "principals").await.unwrap();
    let expected = ["user", "-", "yes", "-", "-", "-", "Readers-*", "-", "-"];
    assert_eq!(row(&listed, "user"), expected);
    run(admin, "set-principal user --read orders")
        .await
        .unwrap();
    assert_eq!(password().await, Some(first));
    let set = format!("set-principal user --no-password --public-key {}", key(6));
    run(admin, &set).await.unwrap();
    assert_eq!(password().await, None);
    run(admin, "remove-principal user").await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn commands_change_topics_and_principals() {
    let checked = async {
        let (cluster, admin) = cluster().await;
        let made = run(
            &admin,
            "create-topic events --partitions 3 --retention-age-secs 60",
        );
        assert!(made.await.unwrap().starts_with("created topic events ("));
        let topics = run(&admin, "topics").await.unwrap();
        assert_eq!(row(&topics, "orders")[1..4], ["4", "configured", "ready"]);
        let created = ["3", "created", "ready", "1m", "-", "-", "-"];
        assert_eq!(row(&topics, "events")[1..], created);
        let twice = run(&admin, "create-topic events --partitions 3").await;
        assert!(twice.unwrap_err().contains("events"));
        let gone = run(&admin, "delete-topic events").await.unwrap();
        assert_eq!(gone, "deleted topic events\n");
        let missing = run(&admin, "delete-topic events").await;
        assert_eq!(missing.unwrap_err(), "no topic events");
        let groups = run(&admin, "groups").await.unwrap();
        assert_eq!(groups, "GROUP  MEMBERS  PARTITIONS  LAG\n");
        let missing = run(&admin, "delete-group orders readers").await;
        assert_eq!(missing.unwrap_err(), "no group orders/readers");

        principals(&admin).await;
        passwords(&admin).await;
        admin.close().await;
        cluster.shutdown().await;
    };
    let checked = tokio::time::timeout(Duration::from_secs(30), checked).await;
    checked.unwrap();
}
