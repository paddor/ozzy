//! `ozzy-admin` commands against real brokers over inproc.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::Bytes;
use clap::Parser;
use ozzy::{
    ConsumerMemberId, GroupReader, GroupReaderConfig,
    admin::{Admin, PublicKey, Reply, Request},
};
use ozzy_config::DeploymentMode;
use ozzy_sim::{broker::Cluster, client::Client};
use ozzy_ui::{
    Severity,
    commands::{Answer, Brokers, Command},
    reading::Reader,
};
use std::time::Duration;
use tokio::time::Instant;

mod stale;

#[derive(Parser)]
struct Line {
    #[command(subcommand)]
    command: Command,
}

/// Run the command `line` names, split at spaces.
async fn answer(brokers: &Brokers, line: &str) -> Result<Answer, String> {
    let words = std::iter::once("ozzy-admin").chain(line.split(' '));
    let line = Line::try_parse_from(words).unwrap();
    line.command.run(brokers).await
}

/// [`answer`] as text.
async fn run(brokers: &Brokers, line: &str) -> Result<String, String> {
    let answer = answer(brokers, line).await?;
    Ok(answer.show(false))
}

/// [`answer`] as JSON.
async fn json(brokers: &Brokers, line: &str) -> serde_json::Value {
    let answer = answer(brokers, line).await.unwrap();
    serde_json::from_str(&answer.show(true)).unwrap()
}

fn key(byte: u8) -> PublicKey {
    PublicKey::from_bytes([byte; 32]).unwrap()
}

/// One broker with a key, an administrator's client, and another one for the
/// commands.
async fn cluster() -> (Cluster, Admin, Brokers) {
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
    let context = cluster.runtime.context().clone();
    let connect = async || {
        let node = key(9).fresh_node_id();
        let admin = Admin::connect_as(&context, &endpoint, node).await;
        admin.unwrap()
    };
    let (admin, asked) = (connect().await, connect().await);
    let brokers = Brokers::new(vec![("local".into(), endpoint.clone(), asked)]);
    (cluster, admin, brokers)
}

/// The cells of the row that starts with `name`.
fn row(text: &str, name: &str) -> Vec<String> {
    let line = text.lines().find(|line| line.starts_with(name));
    let line = line.unwrap_or_else(|| panic!("no {name}:\n{text}"));
    line.split_whitespace().map(str::to_owned).collect()
}

async fn principals(brokers: &Brokers) {
    let (old, new) = (key(4), key(5));
    let set = format!("set-principal billing --public-key {old} --read orders --read in.*");
    let set = run(brokers, &set).await.unwrap();
    assert_eq!(set, "created principal billing\n");
    let listed = run(brokers, "principals").await.unwrap();
    assert_eq!(
        row(&listed, "billing")[1..4],
        [&old.to_string(), "-", "orders,in.*"]
    );
    // Setting it again replaces all it had.
    let set = format!("set-principal billing --public-key {old} --public-key {new} --observe");
    let set = run(brokers, &set).await.unwrap();
    assert_eq!(set, "replaced principal billing\n");
    let listed = run(brokers, "principals").await.unwrap();
    let expected = ["-", "-", "-", "-", "-", "yes", "-"];
    assert_eq!(row(&listed, "billing")[2..], expected);
    assert!(listed.contains(&new.to_string()));
    let listed = json(brokers, "principals").await;
    assert_eq!(
        listed[0]["keys"],
        serde_json::json!([old.to_string(), new.to_string()])
    );
    assert_eq!(listed[0]["observe"], true);
    let gone = run(brokers, "remove-principal billing").await.unwrap();
    assert_eq!(gone, "removed principal billing\n");
    let missing = run(brokers, "remove-principal billing").await;
    assert_eq!(missing.unwrap_err(), "no principal billing");

    let set = format!("set-principal billing --public-key {old}");
    run(brokers, &set).await.unwrap();
    let asked = run(brokers, "reset-principals").await;
    assert!(asked.unwrap_err().contains("--yes"));
    let reset = run(brokers, "reset-principals --yes").await.unwrap();
    assert_eq!(reset, "removed every principal\n");
    assert_eq!(json(brokers, "principals").await, serde_json::json!([]));
}

#[test]
fn a_public_key_that_starts_with_a_hyphen_is_no_option() {
    let key = "-NBC[jJpnpm}vhFlDTT8bHgu4cuSNp:pU^2nUC[.";
    let line = ["ozzy-admin", "set-principal", "billing", "--public-key"];
    let parsed = |key| Line::try_parse_from(line.into_iter().chain([key, "--observe"]));
    assert!(parsed(key).is_ok());
    assert!(parsed("--read").is_err(), "a missing key");
}

/// A password stays until a command changes it or takes it away.
async fn passwords(admin: &Admin, brokers: &Brokers) {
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
    let nobody = run(brokers, "set-principal user --read orders").await;
    assert!(nobody.unwrap_err().contains("a key or a password"));
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), "pencil\nnot this\n").unwrap();
    let set = format!(
        "set-principal user --group Readers-* --password-file {}",
        file.path().display()
    );
    run(brokers, &set).await.unwrap();
    let first = password().await.unwrap();
    assert!(first.matches("pencil"));
    let listed = run(brokers, "principals").await.unwrap();
    let expected = ["user", "-", "yes", "-", "-", "-", "Readers-*", "-", "-"];
    assert_eq!(row(&listed, "user"), expected);
    run(brokers, "set-principal user --read orders")
        .await
        .unwrap();
    assert_eq!(password().await, Some(first));
    let set = format!("set-principal user --no-password --public-key {}", key(6));
    run(brokers, &set).await.unwrap();
    assert_eq!(password().await, None);
    run(brokers, "remove-principal user").await.unwrap();
}

/// The metrics tell of the brokers whether they answer or not.
async fn metrics(brokers: &Brokers, up: u8) {
    let page = run(brokers, "metrics").await.unwrap();
    let up = format!("ozzy_up{{broker=\"broker-0\"}} {up}\n");
    assert!(page.contains(&up), "{page}");
}

/// A healthy broker, and what a program reads of it.
async fn status(brokers: &Brokers) {
    let fine = answer(brokers, "status").await.unwrap();
    assert_eq!(fine.worst, None, "{fine:?}");
    let text = fine.show(false);
    assert!(text.ends_with("nothing wrong\n"), "{text}");
    assert_eq!(row(&text, "broker-0")[1], "up", "{text}");
    let listed = json(brokers, "partitions").await;
    let orders = listed.as_array().unwrap().iter();
    let orders = orders.filter(|row| row["partition"].as_str().unwrap().starts_with("orders/"));
    assert_eq!(orders.filter(|row| row["serves"] == true).count(), 4);
    // The broker's own client, for the catalog.
    let clients = json(brokers, "clients").await;
    assert_eq!(clients[0]["holder"], "broker broker-0");
    assert_eq!(clients[0]["address"], serde_json::Value::Null);
    assert_eq!(clients[0]["brokers"], serde_json::json!(["broker-0"]));
}

/// A broker that nobody can reach is as wrong as can be.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn status_reports_a_broker_that_is_gone() {
    let runtime = ozzy_runtime::replicated::WriterRuntime::new().unwrap();
    let endpoint = format!("inproc://ozzy-admin-{}", uuid::Uuid::now_v7());
    let address = ozzy::admin::Address::from(endpoint.as_str());
    let named = vec![("broker-0".to_owned(), address)];
    let brokers = Brokers::connect(runtime.context(), named).await.unwrap();
    let answer = answer(&brokers, "status").await.unwrap();
    assert_eq!(answer.worst, Some(Severity::Critical));
    let text = answer.show(false);
    assert!(text.contains("not reached yet at inproc://"), "{text}");
    metrics(&brokers, 0).await;
    let asked = run(&brokers, "topics").await;
    assert!(asked.unwrap_err().starts_with("not connected to inproc://"));
    brokers.close().await;
}

/// Topic `events` of three partitions gets a fourth.
async fn partitions(brokers: &Brokers) {
    let grown = run(brokers, "set-partitions events --partitions 4").await;
    assert_eq!(grown.unwrap(), "topic events has 4 partitions\n");
    let topics = run(brokers, "topics").await.unwrap();
    assert_eq!(row(&topics, "events")[1..4], ["4", "created", "ready"]);
    for (line, why) in [
        (
            "set-partitions events --partitions 3",
            "no partition ever goes",
        ),
        (
            "set-partitions orders --partitions 9",
            "the configuration sets",
        ),
        ("set-partitions none --partitions 9", "no topic none"),
    ] {
        let refused = run(brokers, line).await.unwrap_err();
        assert!(refused.contains(why), "{line}: {refused}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn commands_change_topics_and_principals() {
    let checked = async {
        let (cluster, admin, brokers) = cluster().await;
        let made = "create-topic events --partitions 3 --retention-age 1m";
        let made = run(&brokers, made).await;
        assert!(made.unwrap().starts_with("created topic events ("));
        let topics = run(&brokers, "topics").await.unwrap();
        assert_eq!(row(&topics, "orders")[1..4], ["4", "configured", "ready"]);
        let created = ["3", "created", "ready", "1m", "-", "-", "-"];
        assert_eq!(row(&topics, "events")[1..], created);
        let kept = run(&brokers, "set-retention events --bytes 512MiB").await;
        assert_eq!(kept.unwrap(), "topic events keeps at most 1m and 512MiB\n");
        let topics = run(&brokers, "topics").await.unwrap();
        let limited = ["3", "created", "ready", "1m", "512", "MiB", "-", "-"];
        assert_eq!(row(&topics, "events")[1..], limited);
        let kept = run(&brokers, "set-retention events --age 0 --bytes 0").await;
        assert_eq!(kept.unwrap(), "topic events keeps everything\n");
        let refused = run(&brokers, "set-retention events --bytes 1KiB").await;
        let refused = refused.unwrap_err();
        assert!(refused.contains("a byte target is between"), "{refused}");
        let refused = run(&brokers, "set-retention orders --age 7d").await;
        assert!(refused.unwrap_err().contains("the configuration sets"));
        partitions(&brokers).await;
        let twice = run(&brokers, "create-topic events --partitions 3").await;
        assert!(twice.unwrap_err().contains("events"));
        let gone = run(&brokers, "delete-topic events").await.unwrap();
        assert_eq!(gone, "deleted topic events\n");
        let missing = run(&brokers, "delete-topic events").await;
        assert_eq!(missing.unwrap_err(), "no topic events");
        let groups = run(&brokers, "groups").await.unwrap();
        assert_eq!(groups, "GROUP  MEMBERS  PARTITIONS  LAG  MISSED\n");
        let missing = run(&brokers, "delete-group orders readers").await;
        assert_eq!(missing.unwrap_err(), "no group orders/readers");

        principals(&brokers).await;
        passwords(&admin, &brokers).await;
        status(&brokers).await;
        metrics(&brokers, 1).await;
        admin.close().await;
        brokers.close().await;
        cluster.shutdown().await;
    };
    let checked = tokio::time::timeout(Duration::from_secs(30), checked).await;
    checked.unwrap();
}

/// Brokers without keys, and clients of all of them.
async fn keyless(mode: DeploymentMode) -> (Cluster, Brokers) {
    let prefix = format!("inproc://ozzy-admin-{}", uuid::Uuid::now_v7());
    let endpoint = |name: &str| format!("{prefix}-{name}");
    let cluster = Cluster::configured(mode, None, |config| {
        for (name, broker) in &mut config.brokers {
            broker.endpoints.admin = Some(endpoint(name));
        }
    });
    let cluster = cluster.await;
    let mut brokers = Vec::new();
    for (checked, _) in &cluster.configs {
        let name = checked.plan.name.clone();
        let context = cluster.runtime.context();
        let admin = Admin::connect(context, endpoint(&name).as_str()).await;
        brokers.push((name.clone(), endpoint(&name), admin.unwrap()));
    }
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
    (cluster, Brokers::new(brokers))
}

/// Who leads each partition, once all have a leader.
async fn leaders(brokers: &Brokers) -> Vec<(String, String)> {
    loop {
        let rows = json(brokers, "partitions").await;
        let text = |value: &serde_json::Value| Some(value.as_str()?.to_owned());
        let rows = rows.as_array().unwrap().iter();
        let led = rows.map(|row| Some((text(&row["partition"])?, text(&row["leader"])?)));
        if let Some(led) = led.collect() {
            return led;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// How many partitions each of `names` leads.
fn counts(leaders: &[(String, String)], names: &[String]) -> Vec<usize> {
    let count = |name: &String| leaders.iter().filter(|(_, leader)| leader == name).count();
    names.iter().map(count).collect()
}

#[tokio::test(flavor = "current_thread")]
async fn leaders_move_off_a_broker_and_spread_again() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (cluster, brokers) = keyless(DeploymentMode::Three).await;
        let configs = cluster.configs.iter();
        let names: Vec<_> = configs.map(|(one, _)| one.plan.name.clone()).collect();
        let before = leaders(&brokers).await;
        let (partition, leader) = before[0].clone();
        let to = names.iter().find(|name| **name != leader).unwrap();
        let line = format!("move-leader {partition} {to}");
        let moved = run(&brokers, &line).await.unwrap();
        assert_eq!(moved, format!("{to} leads {partition}\n"));
        let again = run(&brokers, &line).await.unwrap();
        assert_eq!(again, format!("{to} leads {partition} already\n"));
        assert!(leaders(&brokers).await.contains(&(partition, to.clone())));

        for name in &names {
            let drained = run(&brokers, &format!("drain {name}")).await.unwrap();
            assert!(drained.starts_with(&format!("{name} leads nothing; moved ")));
            let now = leaders(&brokers).await;
            assert!(!now.iter().any(|(_, leader)| leader == name), "{now:?}");
        }
        let spread = run(&brokers, "balance").await.unwrap();
        assert!(spread.starts_with("the leaders are spread evenly; moved "));
        let counts = counts(&leaders(&brokers).await, &names);
        let (least, most) = (counts.iter().min(), counts.iter().max());
        assert!(most.unwrap() - least.unwrap() <= 1, "{counts:?}");
        let spread = run(&brokers, "balance").await.unwrap();
        assert!(spread.ends_with("moved 0 partitions\n"), "{spread}");

        let wrong = run(&brokers, "drain nobody").await.unwrap_err();
        assert_eq!(wrong, "no broker nobody");
        let wrong = run(&brokers, &format!("move-leader orders {to}")).await;
        assert!(wrong.unwrap_err().contains("no partition orders"));
        brokers.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("moving leaders made no bounded progress");
}

/// The broker that is left names a leader and is ready as before, but it can
/// confirm nothing. It hears of no election: two brokers died at once.
#[tokio::test(flavor = "current_thread")]
async fn a_deployment_without_a_majority_is_critical() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, brokers) = keyless(DeploymentMode::Three).await;
        leaders(&brokers).await;
        let page = run(&brokers, "metrics").await.unwrap();
        assert!(page.contains("ozzy_problems{severity=\"critical\"} 0\n"));
        let serves = |page: &str| {
            let lines = page.lines().filter(|line| line.contains("_serves{"));
            let served = lines.map(|line| line.ends_with(" 1"));
            served.collect::<Vec<_>>()
        };
        assert!(serves(&page).len() >= 4 && !serves(&page).contains(&false));

        cluster.isolate(0, true);
        drop(cluster.stop(2).await);
        drop(cluster.stop(1).await);
        // Each waits for the two that are gone.
        let (found, page, rows) = tokio::join!(
            answer(&brokers, "status"),
            run(&brokers, "metrics"),
            json(&brokers, "partitions"),
        );
        let (found, page) = (found.unwrap(), page.unwrap());
        assert_eq!(found.worst, Some(Severity::Critical), "{found:?}");
        let text = found.show(false);
        assert!(text.contains("2 of 3 brokers do not answer"), "{text}");
        assert!(!page.contains("ozzy_problems{severity=\"critical\"} 0\n"));
        assert!(serves(&page).len() >= 4 && !serves(&page).contains(&true));
        let mut rows = rows.as_array().unwrap().iter();
        assert!(rows.all(|row| row["serves"] == false));
        brokers.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("two brokers stopped without bounded progress");
}

/// Three waves of records, and the parts of those in partition 1.
async fn write(cluster: &Cluster) -> Vec<Vec<Bytes>> {
    let mut writer = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
    let mut written = Vec::new();
    for wave in 0..3 {
        let pending = writer.queue(wave).await;
        let of_one = pending.iter().filter(|one| one.record.partition() == 1);
        written.extend(of_one.map(|one| one.parts.clone()));
        writer.confirm(pending).await;
    }
    writer.close().await;
    written
}

async fn records(cluster: &Cluster, brokers: Brokers) -> Brokers {
    let refused = run(&brokers, "read orders/1").await.unwrap_err();
    assert!(refused.contains("--config"), "{refused}");
    let deployment = &cluster.configs[0].0.deployment;
    let deployment = deployment.deployment().clone();
    let reader = Reader::new(deployment, None).through(cluster.runtime.context().clone());
    let brokers = brokers.reading(Some(reader));
    let empty = run(&brokers, "read orders/1").await.unwrap();
    assert_eq!(empty, "OFFSET  MADE (UTC)  BYTES  ID  RECORD\n");
    let written = write(cluster).await;
    let all = json(&brokers, "read orders/1 --count 100").await;
    let all = all.as_array().unwrap();
    let last = all.len() - 1;
    assert_eq!(
        (all.len(), &all[last]["offset"]),
        (written.len(), &last.into())
    );
    let text = |part: &Bytes| String::from_utf8(part.to_vec()).unwrap();
    for parts in written {
        let parts: Vec<_> = parts.iter().map(text).collect();
        let shown = all
            .iter()
            .any(|row| row["parts"] == serde_json::json!(parts));
        assert!(shown, "{parts:?} in {all:?}");
    }
    let read = async |line: &str| json(&brokers, line).await.as_array().unwrap().clone();
    assert_eq!(read("read orders/1 --count 2").await, all[last - 1..]);
    assert_eq!(read("read orders/1 --from 1 --count 1").await, all[1..2]);
    assert_eq!(read("read orders/1 --since 1h --count 1").await, all[..1]);
    let end = read(&format!("read orders/1 --from {}", last + 1)).await;
    assert_eq!(end, [] as [serde_json::Value; 0]);
    let past = run(&brokers, "read orders/1 --from 99").await.unwrap_err();
    assert!(past.contains("the offset is past the end"), "{past}");
    let missing = run(&brokers, "read orders/9").await.unwrap_err();
    assert_eq!(missing, "no partition orders/9, as in orders/0");
    brokers
}

/// Have group "workers" process one record of `orders`, and stop.
async fn work(cluster: &Cluster) {
    let checked = &cluster.configs[0].0;
    let writer = Client::open_with_runtime(checked, &cluster.runtime).await;
    let links = writer.group_links().await;
    let mut config = GroupReaderConfig::new(ConsumerMemberId::new());
    config.heartbeat = Duration::from_millis(10);
    let mut reader = GroupReader::open(links.clone(), "orders", "workers", config)
        .await
        .unwrap();
    let record = reader.next().await.unwrap();
    drop(reader.acknowledge(record.token).unwrap());
    reader.close().await.unwrap();
    links.shutdown().await.unwrap();
    writer.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_group_goes_on_from_where_the_operator_says() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (cluster, brokers) = keyless(DeploymentMode::Single).await;
        let missing = run(&brokers, "reset-group orders workers --latest").await;
        assert_eq!(missing.unwrap_err(), "no group orders/workers");
        write(&cluster).await;
        work(&cluster).await;
        let end = run(
            &brokers,
            "reset-group orders workers --latest --partition 1",
        )
        .await;
        let end = row(&end.unwrap(), "orders/1")[1].parse::<u64>().unwrap();
        assert!(end > 1);
        let one = json(
            &brokers,
            "reset-group orders workers --offset 1 --partition 1",
        );
        let expected = serde_json::json!([{"partition": "orders/1", "offset": 1}]);
        assert_eq!(one.await, expected);
        let all = json(&brokers, "reset-group orders workers --earliest").await;
        let all = all.as_array().unwrap();
        assert!(all.len() > 1 && all.iter().all(|row| row["offset"] == 0));

        let since = "reset-group orders workers --since 1h";
        let refused = run(&brokers, since).await.unwrap_err();
        assert!(refused.contains("--config"), "{refused}");
        let deployment = cluster.configs[0].0.deployment.deployment().clone();
        let reader = Reader::new(deployment, None).through(cluster.runtime.context().clone());
        let brokers = brokers.reading(Some(reader));
        assert_eq!(json(&brokers, since).await.as_array().unwrap(), all);
        let past = "reset-group orders workers --offset 99 --partition 1";
        let past = run(&brokers, past).await.unwrap_err();
        let outside = format!("offset 99 is outside the records, 0 to {end}");
        assert!(past.ends_with(&outside), "{past}");
        let nowhere = run(
            &brokers,
            "reset-group orders workers --latest --partition 77",
        )
        .await;
        let nowhere = nowhere.unwrap_err();
        assert!(nowhere.ends_with("no partition 77"), "{nowhere}");
        let unsaid = Line::try_parse_from(["ozzy-admin", "reset-group", "orders", "workers"]);
        assert!(unsaid.is_err(), "it has to say where to");
        brokers.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("resetting a group made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn records_show_from_where_the_operator_says() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (cluster, brokers) = keyless(DeploymentMode::Single).await;
        records(&cluster, brokers).await.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("reading made no bounded progress");
}
