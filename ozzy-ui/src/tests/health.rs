//! What counts as a problem when brokers are gone, or say too little.

use super::*;

fn critical(app: &App) -> Vec<String> {
    let found = wrong(app).into_iter();
    let found = found.filter(|(severity, _)| *severity == Severity::Critical);
    found.map(|(_, what)| what).collect()
}

/// The broker that is left goes on naming a leader, so nothing it says tells
/// of the outage.
#[test]
fn a_majority_of_brokers_that_is_gone_is_one_critical_problem() {
    let mut app = connected();
    for broker in 0..3 {
        app.reply(broker, reported(vec![status(0, 5, A), status(1, 5, A)]));
    }
    app.link(1, false);
    assert_eq!(critical(&app), [] as [String; 0]);
    app.link(2, false);
    let two = "deployment: 2 of 3 brokers do not answer, so no write is confirmed";
    assert_eq!(critical(&app), [two]);
    let rows = app.partitions();
    assert!(!app.cluster.serves(&rows[0]));
    app.link(0, false);
    let all = "deployment: 3 of 3 brokers do not answer, so no write is confirmed";
    assert_eq!(critical(&app), [all]);
    app.link(0, true);
    app.link(2, true);
    assert_eq!(critical(&app), [] as [String; 0]);
    let rows = app.partitions();
    assert!(app.cluster.serves(&rows[0]));
}

/// None of them was ever there.
#[test]
fn brokers_that_never_answered_count_as_gone() {
    let app = console();
    let all = "deployment: 3 of 3 brokers do not answer, so no write is confirmed";
    assert_eq!(critical(&app), [all]);
}

/// The admin endpoints of the others may only work on their own hosts.
#[test]
fn brokers_that_a_connected_one_is_linked_to_are_not_gone() {
    for names in [
        ["broker-a", "broker-b", "broker-c"],
        ["one", "two", "three"],
    ] {
        let named = names.map(|name| (name.to_owned(), format!("ipc://@{name}")));
        let mut app = App::new(named);
        app.link(0, true);
        app.reply(0, broker_of(A));
        app.reply(0, reported(vec![status(0, 5, A)]));
        let links = |up: [bool; 2]| {
            Reply::Connections(Connections {
                brokers: vec![(B, up[0]), (C, up[1])],
                clients: 0,
                clock_paused: false,
                clock_offsets: Vec::new(),
            })
        };
        for up in [[true, true], [false, true]] {
            app.reply(0, links(up));
            assert_eq!(critical(&app), [] as [String; 0], "{names:?} {up:?}");
            assert!(app.cluster.serves(&app.partitions()[0]));
        }
        app.reply(0, links([false, false]));
        let two = "deployment: 2 of 3 brokers do not answer, so no write is confirmed";
        assert_eq!(critical(&app), [two], "{names:?}");
        assert!(!app.cluster.serves(&app.partitions()[0]));
    }
}

/// A console of `watched` brokers of three, all of which have said who they
/// are.
fn part(watched: &[NodeId]) -> App {
    let names = watched.iter().map(|id| (id.to_string(), id.to_string()));
    let mut app = App::new(names);
    for (index, id) in watched.iter().enumerate() {
        app.link(index, true);
        app.reply(index, broker_of(*id));
        app.reply(index, reported(vec![status(0, 5, A)]));
    }
    app
}

/// Brokers nobody asked may well run.
#[test]
fn brokers_that_are_not_watched_do_not_count_as_gone() {
    let app = part(&[A]);
    assert_eq!(wrong(&app), []);
    assert!(app.cluster.serves(&app.partitions()[0]));
    let mut app = part(&[A]);
    app.link(0, false);
    let gone = format!("broker-a: gone from {A}");
    assert_eq!(critical(&app), [gone]);
    let mut app = part(&[A, B]);
    app.link(1, false);
    assert_eq!(critical(&app), [] as [String; 0]);
    app.link(0, false);
    let both = "deployment: 2 of 3 brokers do not answer, so no write is confirmed";
    assert_eq!(critical(&app), [both]);
}

/// A broker without peers, or one that just started, has no samples of their
/// clocks. That says nothing about its own.
#[test]
fn clocks_disagree_only_once_there_are_samples() {
    let mut app = connected();
    let paused = |clock_offsets| {
        Reply::Connections(Connections {
            brokers: vec![(B, true), (C, true)],
            clients: 0,
            clock_paused: true,
            clock_offsets,
        })
    };
    app.reply(0, paused(Vec::new()));
    assert_eq!(wrong(&app), []);
    app.reply(0, paused(vec![(B, 9_000)]));
    let disagree = "broker-a: its clock and the others' disagree 9000 ms";
    assert_eq!(wrong(&app), [(Severity::Warning, disagree.to_owned())]);
}

/// What a silent broker said before does not count, and only an answer brings
/// it back, not its connection.
#[test]
fn a_silent_broker_counts_as_gone() {
    let mut app = connected();
    app.reply(0, reported(vec![status(0, 5, A)]));
    app.failed(0, "no reply in 5 s");
    app.link(0, true);
    let silent = "broker-a: no reply in 5 s";
    assert_eq!(wrong(&app), [(Severity::Warning, silent.to_owned())]);
    assert!(app.partitions()[0].replicas.is_empty());
    assert_shows(&mut app, &["2 of 3 brokers", "silent"]);
    app.failed(1, "no reply in 5 s");
    let two = "deployment: 2 of 3 brokers do not answer, so no write is confirmed";
    assert_eq!(critical(&app), [two]);
    app.reply(0, Reply::Error("not allowed".into()));
    app.reply(1, reported(Vec::new()));
    assert_eq!(critical(&app), [] as [String; 0]);
    assert_eq!(app.partitions()[0].replicas.len(), 1);
}
