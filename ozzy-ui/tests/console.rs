//! The console against a real broker on inproc and memory storage.
#![allow(clippy::unwrap_used, clippy::panic, reason = "test code")]

use ozzy_config::{DeploymentMode, HostResources};
use ozzy_proto::ConsumerMemberId;
use ozzy_runtime::replicated::{GroupReader, GroupReaderConfig, WriterRuntime};
use ozzy_sim::broker::{Shape, deployment_with_resources, start_brokers};
use ozzy_ui::{
    Action, App, Key,
    client::{Client, Update},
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

/// Wait for the handshake, then apply every reply of one refresh and any
/// command reply that arrives meanwhile.
async fn refresh(client: &mut Client, app: &mut App) {
    let requests = app.requests();
    while !client.refresh(&requests).await {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    app.link(true);
    let mut replies = 0;
    while replies < requests.len() {
        match client.update().await {
            Update::Reply(reply) => {
                app.reply(reply);
                replies += 1;
            }
            Update::Command(reply) => app.command_reply(reply),
            Update::Failed(message) | Update::CommandFailed(message) => panic!("{message}"),
        }
    }
}

fn screen(app: &mut App) -> String {
    let mut terminal = Terminal::new(TestBackend::new(170, 30)).unwrap();
    terminal.draw(|frame| app.draw(frame)).unwrap();
    terminal.backend().to_string()
}

/// The value after `label` on the screen, such as `Commits/s` on the
/// Broker screen.
fn value<'a>(text: &'a str, label: &str) -> &'a str {
    let line = text.lines().find(|line| line.contains(label)).unwrap();
    let rest = &line[line.find(label).unwrap() + label.len()..];
    rest.split_whitespace().next().unwrap()
}

fn assert_shows(text: &str, expected: &[&str]) {
    for expected in expected {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
}

/// Every partition shows its storage, and the selected one its limits. A
/// busy journal answers without its committed state, so refresh until the
/// limits show.
async fn assert_partitions(client: &mut Client, app: &mut App) {
    app.key(Key::Char('2'));
    let text = loop {
        let text = screen(app);
        // The partition of the catalog topic gets its name once the
        // console has asked for the facts again.
        if text.contains("retention") && text.contains("__catalog/0") {
            break text;
        }
        refresh(client, app).await;
    };
    assert_shows(
        &text,
        &[
            "orders/0",
            "orders/2",
            "local",
            "Next offset",
            "Segs",
            "retention keep all (revision 1)",
        ],
    );
}

/// One member reads; the Groups screen shows it on every partition's
/// cursor once its plan and assignments commit, and the Broker screen
/// counts it as a client, beside the writer and the broker's own catalog
/// owner.
async fn assert_groups(writer: &ozzy_sim::client::Client, client: &mut Client, app: &mut App) {
    let member = ConsumerMemberId::new();
    let links = writer.group_links().await;
    let mut reader = GroupReader::open(
        links.clone(),
        "orders",
        "workers",
        GroupReaderConfig::new(member),
    )
    .await
    .unwrap();
    let record = reader.next().await.unwrap();
    drop(reader.acknowledge(record.token).unwrap());
    app.key(Key::Char('3'));
    let text = loop {
        refresh(client, app).await;
        let text = screen(app);
        // The members table and three owned cursors.
        if text.matches(&member.to_string()).count() == 4 {
            break text;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_shows(&text, &["orders/workers", "plan revision", "orders/1"]);
    refresh(client, app).await;
    app.key(Key::Char('1'));
    assert_shows(&screen(app), &["3 of", "Groups         1"]);
    reader.close().await.unwrap();
    links.shutdown().await.unwrap();
    assert_delete(client, app).await;
}

/// The console deletes the group after asking.
async fn assert_delete(client: &mut Client, app: &mut App) {
    app.key(Key::Char('3'));
    app.key(Key::Char('d'));
    assert_shows(&screen(app), &["Delete group orders/workers? y deletes"]);
    let Action::Command(request) = app.key(Key::Char('y')) else {
        panic!("a delete command expected");
    };
    client.command(&request).unwrap();
    loop {
        refresh(client, app).await;
        if screen(app).contains("deleted group orders/workers") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The broker's log has the deletion after the next refresh.
    refresh(client, app).await;
    app.key(Key::Char('5'));
    assert_shows(
        &screen(app),
        &["admin deleted consumer group orders/workers"],
    );
}

/// Send the command a key made and refresh until the screen shows `done`.
async fn run(client: &mut Client, app: &mut App, action: Action, done: &str) {
    let Action::Command(request) = action else {
        panic!("a command expected, not {action:?}");
    };
    client.command(&request).unwrap();
    while !screen(app).contains(done) {
        refresh(client, app).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The console creates a topic from its form, lists it with its
/// partitions, and deletes it after asking.
async fn assert_topics(client: &mut Client, app: &mut App) {
    app.key(Key::Char('6'));
    refresh(client, app).await;
    assert_shows(&screen(app), &["orders", "configured", "created: 0 of 2"]);
    app.key(Key::Char('n'));
    for char in "events".chars() {
        app.key(Key::Char(char));
    }
    app.key(Key::Down);
    app.key(Key::Char('2'));
    let create = app.key(Key::Enter);
    run(client, app, create, "created topic events").await;
    // The reply asked for the facts and the topics again.
    refresh(client, app).await;
    assert_shows(
        &screen(app),
        &["events", "created: 1 of 2, partitions 2 of 4"],
    );
    app.key(Key::Char('2'));
    refresh(client, app).await;
    assert_shows(&screen(app), &["events/0", "events/1", "__catalog/0"]);

    app.key(Key::Char('6'));
    app.key(Key::Down);
    app.key(Key::Char('d'));
    assert_shows(&screen(app), &["Delete topic events? y deletes"]);
    let delete = app.key(Key::Char('y'));
    run(client, app, delete, "deleted topic events").await;
    // The partitions go once the console has asked for the facts again.
    app.key(Key::Char('2'));
    while screen(app).contains("events/") {
        refresh(client, app).await;
    }
    app.key(Key::Char('6'));
    assert_shows(&screen(app), &["created: 0 of 2"]);
    app.key(Key::Char('5'));
    refresh(client, app).await;
    assert_shows(
        &screen(app),
        &["admin created topic events", "admin deleted topic"],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn console_shows_a_serving_broker() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = PathBuf::from(format!("/ozzy-simulation-{}", Uuid::now_v7()));
        let endpoint = format!("inproc://ozzy-ui-{}", Uuid::now_v7());
        let runtime = WriterRuntime::new().unwrap();
        let shape = Shape {
            mode: DeploymentMode::Single,
            partitions: 3,
        };
        let deployment = deployment_with_resources(&root, shape, &host(), |config| {
            for broker in config.brokers.values_mut() {
                broker.endpoints.admin = Some(endpoint.clone());
            }
            config.runtime_topics = Some(ozzy_config::TopicClass {
                max_topics: 2,
                max_partitions: 4,
                segment_bytes: 4 << 20,
                max_append_bytes: 64 << 10,
                deduplication: None,
            });
        });
        let checked = deployment[0].0.clone();
        let brokers = Box::pin(start_brokers(&runtime, deployment, false)).await;
        brokers[0].ready().await.unwrap();
        let mut client = Client::connect(runtime.context(), endpoint.as_str())
            .await
            .unwrap();
        let mut app = App::new(&endpoint);
        // The broker's own catalog owner is its first client.
        while !screen(&mut app).contains("1 of") {
            refresh(&mut client, &mut app).await;
        }
        // Records confirmed between two refreshes give rates.
        let mut writer = ozzy_sim::client::Client::open_with_runtime(&checked, &runtime).await;
        let pending = writer.queue(0).await;
        writer.confirm(pending).await;
        refresh(&mut client, &mut app).await;
        let text = screen(&mut app);
        // The writer is the second client.
        assert_shows(&text, &["broker-0", "connected", "2 of", "Tab/1-7"]);
        assert!(!text.contains("Replication"), "{text}");
        assert_ne!(value(&text, "Commits/s"), "0", "{text}");
        assert_ne!(value(&text, "Appends confirmed"), "0", "{text}");
        assert_partitions(&mut client, &mut app).await;
        app.key(Key::Char('4'));
        assert_shows(
            &screen(&mut app),
            &["all threads", "ozzy/shard/0", "exited", "shard_turn"],
        );
        assert_groups(&writer, &mut client, &mut app).await;
        assert_topics(&mut client, &mut app).await;
        writer.close().await;
        client.close().await;
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}
