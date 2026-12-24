//! The console against a real broker on inproc and memory storage.
#![allow(clippy::unwrap_used, clippy::panic, reason = "test code")]

use ozzy::admin::Address;
use ozzy_config::{DeploymentMode, HostResources};
use ozzy_proto::ConsumerMemberId;
use ozzy_runtime::replicated::{GroupReader, GroupReaderConfig, WriterRuntime};
use ozzy_sim::broker::{Shape, deployment_with_resources, start_brokers};
use ozzy_ui::{
    Action, App, Key, Screen,
    client::Clients,
    reading::{Reader, Reading},
};
use ratatui::{Terminal, backend::TestBackend};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
use uuid::Uuid;

fn host() -> HostResources {
    HostResources {
        cpus: BTreeMap::from([(0, Some(0))]),
        memory_nodes: [0].into(),
        memory_bytes: 16 << 30,
        linux_aio: true,
    }
}

/// The console and its clients.
struct Console {
    clients: Clients,
    app: App,
}

impl Console {
    async fn connect(runtime: &WriterRuntime, endpoints: &[String]) -> Self {
        let brokers = endpoints.iter().map(|endpoint| {
            let address = Address::from(endpoint.as_str());
            (endpoint.clone(), address)
        });
        let connected = Clients::connect(runtime.context(), brokers.collect()).await;
        let (clients, app) = connected.unwrap();
        Self { clients, app }
    }

    /// Wait for every handshake, then apply every reply of one refresh, and
    /// any command reply that arrives meanwhile.
    async fn refresh(&mut self) {
        while !self.clients.look(&mut self.app).await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.clients.refresh(&mut self.app).await;
        while self.clients.refreshing() {
            self.clients.update(&mut self.app).await;
        }
    }

    /// Press `key`, and send the command that it makes, if any.
    fn press(&mut self, key: Key) {
        if let Action::Command(requests) = self.app.key(key) {
            self.clients.command(&mut self.app, requests);
        }
    }

    fn type_text(&mut self, text: &str) {
        for char in text.chars() {
            self.press(Key::Char(char));
        }
    }

    /// Turn to the screen with this title.
    fn show(&mut self, title: &str) {
        let screens = self.app.screens().into_iter();
        let titles: Vec<_> = screens.map(Screen::title).collect();
        let index = titles.iter().position(|one| *one == title);
        let digit = char::from_digit(index.unwrap() as u32 + 1, 10);
        self.press(Key::Char(digit.unwrap()));
    }

    /// Refresh until the screen shows all of `expected`.
    async fn until(&mut self, expected: &[&str]) -> String {
        loop {
            let text = screen(&mut self.app);
            if expected.iter().all(|expected| text.contains(expected)) {
                return text;
            }
            self.refresh().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

fn screen(app: &mut App) -> String {
    let mut terminal = Terminal::new(TestBackend::new(170, 40)).unwrap();
    terminal.draw(|frame| app.draw(frame)).unwrap();
    terminal.backend().to_string()
}

fn assert_shows(app: &mut App, expected: &[&str]) {
    let text = screen(app);
    for expected in expected {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
}

/// Every partition shows its storage, and the selected one its limits. The
/// partition of the catalog topic gets its name once the console has asked
/// for the facts again.
async fn partitions(console: &mut Console) {
    console.show("Partitions");
    let expected = [
        "__catalog/0",
        "orders/0",
        "orders/2",
        "ready",
        "Next offset",
        "Segs",
        "retention",
    ];
    console.until(&expected).await;
}

/// Enter shows what a partition holds.
async fn records(console: &mut Console, reader: Reader) {
    let mut reading = Reading::new(Some(reader));
    console.press(Key::Down);
    let Action::Read(span) = console.app.key(Key::Enter) else {
        panic!("nothing to read:\n{}", screen(&mut console.app));
    };
    reading.read(&console.app, span);
    console.app.read(reading.next().await);
    let expected = [
        "Records of orders/0: 0 to 3, the next gets 4",
        "Record 3, ID",
    ];
    assert_shows(&mut console.app, &expected);
    console.press(Key::Esc);
}

/// One member reads; the Groups screen shows it on every partition's
/// cursor once its plan and assignments commit. Then the console deletes the
/// group after asking.
async fn groups(writer: &ozzy_sim::client::Client, console: &mut Console) {
    let member = ConsumerMemberId::new();
    let links = writer.group_links().await;
    let config = GroupReaderConfig::new(member);
    let mut reader = GroupReader::open(links.clone(), "orders", "workers", config)
        .await
        .unwrap();
    let record = reader.next().await.unwrap();
    drop(reader.acknowledge(record.token).unwrap());
    console.show("Groups");
    let member = member.to_string();
    // The members table and three owned cursors.
    while screen(&mut console.app).matches(&member).count() != 4 {
        console.refresh().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let expected = ["orders/workers", "plan revision", "orders/1"];
    assert_shows(&mut console.app, &expected);
    console.show("Clients");
    console.until(&["orders/workers", "writes, reads"]).await;
    console.show("Groups");
    reader.close().await.unwrap();
    links.shutdown().await.unwrap();

    // Without members, it goes on from where the operator says. The cursors
    // still name who had them last.
    while screen(&mut console.app).matches(&member).count() == 4 {
        console.refresh().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    console.press(Key::Char('e'));
    console.type_text("0");
    console.press(Key::Enter);
    let question = "Have group orders/workers go on from offset 0 of every partition?";
    assert_shows(&mut console.app, &[question]);
    console.press(Key::Char('y'));
    console
        .until(&["group orders/workers goes on from 0:0, 1:0"])
        .await;

    console.press(Key::Char('d'));
    let question = "Delete group orders/workers? y deletes";
    assert_shows(&mut console.app, &[question]);
    console.press(Key::Char('y'));
    console.until(&["deleted group orders/workers"]).await;
    console.show("Logs");
    let logged = "admin deleted consumer group orders/workers";
    console.until(&[logged]).await;
}

/// The console creates a topic from its form, lists it with its partitions,
/// and deletes it after asking.
async fn topics(console: &mut Console) {
    console.show("Topics");
    let expected = ["orders", "configured", "created: 0 of 2"];
    console.until(&expected).await;
    console.press(Key::Char('n'));
    console.type_text("events");
    console.press(Key::Down);
    console.type_text("2");
    console.press(Key::Enter);
    console.until(&["created topic events"]).await;
    let expected = ["events", "created: 1 of 2, partitions 2 of 4"];
    console.until(&expected).await;
    console.show("Partitions");
    let expected = ["events/0", "events/1", "__catalog/0"];
    console.until(&expected).await;

    console.show("Topics");
    console.press(Key::Char('/'));
    console.type_text("events");
    console.press(Key::Enter);
    console.press(Key::Char('d'));
    let question = "Delete topic events? y deletes";
    assert_shows(&mut console.app, &[question]);
    console.press(Key::Char('y'));
    console.until(&["deleted topic events"]).await;
    console.press(Key::Esc);
    console.until(&["created: 0 of 2"]).await;
    // The partitions go once the console has asked for the facts again.
    console.show("Partitions");
    while screen(&mut console.app).contains("events/") {
        console.refresh().await;
    }
    console.show("Logs");
    let expected = ["admin created topic events", "admin deleted topic"];
    console.until(&expected).await;
}

/// Brokers with an admin endpoint each, which this gives too.
fn deployment(
    mode: DeploymentMode,
) -> (
    Vec<String>,
    Vec<(ozzy_broker::CheckedConfig, ozzy_config::BrokerIdentity)>,
) {
    let root = PathBuf::from(format!("/ozzy-simulation-{}", Uuid::now_v7()));
    let shape = Shape {
        mode,
        partitions: 3,
    };
    let mut endpoints = Vec::new();
    let run = Uuid::now_v7();
    let deployment = deployment_with_resources(&root, shape, &host(), |config| {
        endpoints.clear();
        for (name, broker) in &mut config.brokers {
            let endpoint = format!("inproc://ozzy-ui-{name}-{run}");
            broker.endpoints.admin = Some(endpoint.clone());
            endpoints.push(endpoint);
        }
        config.runtime_topics = Some(ozzy_config::TopicClass {
            max_topics: 2,
            max_partitions: 4,
            segment_bytes: 4 << 20,
            max_append_bytes: 64 << 10,
            deduplication: None,
        });
    });
    (endpoints, deployment)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn console_shows_a_serving_broker() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (endpoints, deployment) = deployment(DeploymentMode::Single);
        let runtime = WriterRuntime::new().unwrap();
        let checked = deployment[0].0.clone();
        let brokers = Box::pin(start_brokers(&runtime, deployment, false)).await;
        brokers[0].ready().await.unwrap();
        let mut console = Console::connect(&runtime, &endpoints).await;
        // The broker's own catalog owner is its first client.
        console.until(&["1 of", "nothing wrong"]).await;
        // Records confirmed between two refreshes give rates.
        let mut writer = ozzy_sim::client::Client::open_with_runtime(&checked, &runtime).await;
        let pending = writer.queue(0).await;
        writer.confirm(pending).await;
        console.refresh().await;
        // The writer is the second client.
        let expected = ["broker-0", "up", "2 of", "Appends confirmed"];
        assert_shows(&mut console.app, &expected);
        assert!(!screen(&mut console.app).contains("Replication"));
        partitions(&mut console).await;
        let config = checked.deployment.deployment().clone();
        let reader = Reader::new(config, None).through(runtime.context().clone());
        records(&mut console, reader).await;
        console.show("Counters");
        let expected = ["all threads", "ozzy/shard/0", "exited", "shard_turn"];
        assert_shows(&mut console.app, &expected);
        groups(&writer, &mut console).await;
        topics(&mut console).await;
        writer.close().await;
        console.clients.close().await;
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// Three brokers in one console, which notices when one goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_console_shows_every_broker() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (endpoints, deployment) = deployment(DeploymentMode::Three);
        let runtime = WriterRuntime::new().unwrap();
        let mut brokers = Box::pin(start_brokers(&runtime, deployment, false)).await;
        for broker in &brokers {
            broker.ready().await.unwrap();
        }
        let mut console = Console::connect(&runtime, &endpoints).await;
        console.until(&["3 of 3 brokers", "nothing wrong"]).await;
        console.show("Replication");
        let text = console.until(&["Copies of", "leader", "follower"]).await;
        assert!(!text.contains("down"), "{text}");

        brokers.remove(2).shutdown().await.unwrap();
        console.show("Overview");
        while !screen(&mut console.app).contains("2 of 3 brokers") {
            console.clients.look(&mut console.app).await;
            console.clients.refresh(&mut console.app).await;
            while console.clients.refreshing() {
                console.clients.update(&mut console.app).await;
            }
        }
        let expected = ["broker-2", "gone", "one copy less"];
        assert_shows(&mut console.app, &expected);
        console.clients.close().await;
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}
