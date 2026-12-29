//! What counts as a problem when brokers are gone, or say too little.

use super::*;
use ozzy_proto::admin::RefusalKind;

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
    app.reply(0, Reply::refused(RefusalKind::NotAllowed, "not allowed"));
    app.reply(1, reported(Vec::new()));
    assert_eq!(critical(&app), [] as [String; 0]);
    assert_eq!(app.partitions()[0].replicas.len(), 1);
}

/// Broker-a leads both partitions, and broker-c lacks what it retired.
#[test]
fn a_copy_that_cannot_catch_up_is_a_problem_that_says_what_it_needs() {
    let mut app = connected();
    let led = |index| PartitionStatus {
        followers: vec![(B, 5_000), (C, 10)],
        ..status(index, 5_000, A)
    };
    app.reply(0, reported(vec![led(0), led(1)]));
    app.reply(1, reported(vec![status(0, 5_000, A), status(1, 5_000, A)]));
    let copy = |index, wait| PartitionStatus {
        state: PartitionState::CatchingUp(wait),
        ready: false,
        ..status(index, 0, A)
    };
    // While it takes the checkpoint, it is only behind.
    app.reply(2, reported(vec![copy(0, None), copy(1, None)]));
    let behind = "orders/0, orders/1: broker-c is far behind";
    assert_eq!(wrong(&app), [(Severity::Warning, behind.to_owned())]);
    show(&mut app, Screen::Replication);
    assert_shows(&mut app, &["catching up", "4,990"]);
    for (wait, role, what) in [
        (
            CheckpointWait::Room,
            "waits for room",
            "broker-c has no room to catch up",
        ),
        (
            CheckpointWait::Memory,
            "waits for memory",
            "broker-c has no memory to catch up",
        ),
        (
            CheckpointWait::Unfit,
            "cannot catch up",
            "broker-c cannot take the checkpoint it needs",
        ),
    ] {
        app.reply(2, reported(vec![copy(0, Some(wait)), copy(1, None)]));
        let expected = [
            (Severity::Warning, format!("orders/0: {what}")),
            (
                Severity::Warning,
                "orders/1: broker-c is far behind".to_owned(),
            ),
        ];
        assert_eq!(wrong(&app), expected);
        assert_shows(&mut app, &[role]);
    }
}

/// One damaged copy of three can be repaired. The only one cannot.
#[test]
fn a_damaged_copy_is_a_problem_that_says_whether_others_can_repair_it() {
    let damaged = |index, committed| {
        let mut log = log(committed, Vec::new(), Vec::new());
        log.damaged_segments = 2;
        PartitionStatus {
            log: Some(log),
            ..status(index, committed, A)
        }
    };
    let mut app = connected();
    app.reply(0, reported(vec![status(0, 10, A), status(1, 10, A)]));
    app.reply(1, reported(vec![damaged(0, 10), status(1, 10, A)]));
    let what = "orders/0: broker-b has damaged segments";
    assert_eq!(wrong(&app), [(Severity::Warning, what.to_owned())]);
}

/// It has a leader, although nobody else says so.
#[test]
fn a_copy_that_catches_up_and_answers_alone_reports_no_election() {
    let mut app = part(&[C]);
    let copy = PartitionStatus {
        state: PartitionState::CatchingUp(None),
        ready: false,
        ..status(0, 0, A)
    };
    app.reply(0, reported(vec![copy]));
    let rows = app.partitions();
    assert_eq!(rows[0].leader(), Some(A));
    assert_eq!(Cluster::behind(&rows[0], C), Behind::Unknown);
    // It does not know whether the others serve the partition.
    assert_eq!(wrong(&app), []);
}

/// What it says of its leader is no news when the others look for a new one.
#[test]
fn a_copy_that_catches_up_hides_no_election() {
    let mut app = part(&[A, B, C]);
    let row = |state, leader| PartitionStatus {
        state,
        leader,
        ready: false,
        ..status(0, 0, A)
    };
    app.reply(0, reported(vec![row(PartitionState::Electing, None)]));
    app.reply(1, reported(vec![row(PartitionState::Electing, None)]));
    app.reply(
        2,
        reported(vec![row(PartitionState::CatchingUp(None), Some(A))]),
    );
    let expected = [(Severity::Critical, "orders/0: no leader".to_owned())];
    assert_eq!(wrong(&app), expected);
}
