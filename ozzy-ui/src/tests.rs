use crate::{
    Action, App, Key, Mouse, Screen,
    app::Pane,
    model::{Behind, OVERVIEW, REPAIRS},
};
use ozzy_proto::{
    ConsumerGroupId, ConsumerMemberId, GroupId, NodeId, TopicId,
    access::{Password, Principal},
    admin::{
        Broker, Connections, Counters, EventKind, GroupCursor, GroupStatus, LogEntry, LogLevel,
        NewTopic, PartitionLog, PartitionName, PartitionState, PartitionStatus, Partitions,
        PrincipalRow, Reply, Request, TopicOrigin, TopicPolicy, TopicRow, TopicState, Topics,
    },
};
use ratatui::{Terminal, backend::TestBackend};
use std::num::NonZeroU64;

const A: NodeId = NodeId::from_bytes([1; 16]);
const B: NodeId = NodeId::from_bytes([2; 16]);
const C: NodeId = NodeId::from_bytes([3; 16]);
const WORKERS: ConsumerGroupId = ConsumerGroupId::from_bytes([7; 16]);
const MEMBER: ConsumerMemberId = ConsumerMemberId::from_bytes([8; 16]);

fn group(index: u8) -> GroupId {
    GroupId::from_bytes([index; 16])
}

fn broker() -> Reply {
    Reply::Broker(Broker {
        name: "broker-a".into(),
        id: A,
        pid: 42,
        uptime_ms: 1_000,
        max_clients: 64,
        shards: 2,
        brokers: vec![
            ("broker-a".into(), A),
            ("broker-b".into(), B),
            ("broker-c".into(), C),
        ],
        partitions: (0..3)
            .map(|index| PartitionName {
                group: group(index),
                topic: "orders".into(),
                partition: u32::from(index),
                shard: u32::from(index % 2),
            })
            .collect(),
    })
}

fn status(index: u8, committed: u64, leader: NodeId) -> PartitionStatus {
    PartitionStatus {
        group: group(index),
        state: PartitionState::Normal,
        ready: true,
        disk_pending: false,
        view: 1,
        leader: Some(leader),
        accepted: committed,
        committed,
        applied: committed,
        pending_operations: 0,
        pending_body_bytes: 0,
        validation_cycles: 0,
        reclaimed_bytes: 0,
        written: committed,
        durable: committed,
        leader_commit: committed,
        followers: Vec::new(),
        log: None,
    }
}

/// Partition 2's shard did not answer.
fn partitions(uptime_ms: u64, committed: u64) -> Reply {
    Reply::Partitions(Partitions {
        uptime_ms,
        topics: 0,
        missing_shards: 1,
        rows: vec![status(0, committed, A), status(1, 7, B)],
    })
}

/// Two threads share a name; the second one counts faster.
fn counters(uptime_ms: u64, turns: u64) -> Reply {
    Reply::Counters(Counters {
        uptime_ms,
        events: vec![
            ("shard_turn".into(), EventKind::Count),
            ("io_write_bytes".into(), EventKind::Count),
            ("dedup_live_entries".into(), EventKind::Gauge),
            ("io_failed".into(), EventKind::Count),
        ],
        totals: vec![3 * turns, 4096 * turns, 5, 0],
        threads: vec![
            ("ozzy/shard/0".into(), vec![turns, 0, 7, 0]),
            (
                "ozzy/shard/0".into(),
                vec![2 * turns, 4096 * turns, u64::MAX - 1, 0],
            ),
            ("exited".into(), vec![0; 4]),
        ],
    })
}

fn screen(app: &mut App) -> String {
    let mut terminal = Terminal::new(TestBackend::new(170, 24)).unwrap();
    terminal.draw(|frame| app.draw(frame)).unwrap();
    terminal.backend().to_string()
}

#[test]
fn partitions_show_names_leaders_rates_and_silent_shards() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.reply(partitions(1_000, 10));
    app.reply(partitions(3_000, 30));
    assert_eq!(app.key(Key::Char('2')), Action::None);
    let text = screen(&mut app);
    assert!(text.contains("silent shards: 1"), "{text}");
    for expected in [
        "orders/0",
        "broker-a",
        "orders/1",
        "broker-b",
        "10.0",
        "no answer",
    ] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
    let summary = app.facts.summary();
    assert_eq!(
        (summary.partitions, summary.ready, summary.leading),
        (3, 2, 1)
    );
    assert!((summary.rate - 10.0).abs() < f64::EPSILON);
}

#[test]
fn thread_rates_follow_threads_by_name_and_place() {
    let mut app = App::new("ipc://@admin");
    app.reply(counters(1_000, 10));
    app.reply(counters(2_000, 20));
    app.key(Key::Char('5'));
    let totals = app.event_rows();
    assert_eq!(
        totals.iter().map(|row| row.name).collect::<Vec<_>>(),
        ["shard_turn", "io_write_bytes", "dedup_live_entries"]
    );
    assert_eq!(totals[0].rate, Some(30.0));
    assert_eq!(totals[2].rate, None);
    app.key(Key::Down);
    app.key(Key::Down);
    let second = app.event_rows();
    assert_eq!(second[0].rate, Some(20.0));
    assert_eq!(second[1].rate, Some(40_960.0));
    let text = screen(&mut app);
    for expected in ["all threads", "exited", "40.0 KiB", "-2", "(zeros hidden)"] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
    app.key(Key::Char('z'));
    assert_eq!(app.event_rows().len(), 4);
    // The event pane keeps its selection inside its rows.
    app.key(Key::Right);
    app.key(Key::End);
    assert_eq!(app.event_table.selected(), Some(3));
    app.key(Key::Char('z'));
    screen(&mut app);
    assert_eq!(app.event_table.selected(), Some(2));
}

#[test]
fn restarts_and_lost_links_ask_for_broker_facts_again() {
    let mut app = App::new("ipc://@admin");
    assert_eq!(
        app.requests(),
        [
            Request::Broker,
            Request::Counters,
            Request::Partitions,
            Request::Connections,
            Request::Logs,
            Request::Topics,
        ]
    );
    app.link(false);
    assert!(screen(&mut app).contains("connecting"));
    app.link(true);
    app.reply(broker());
    app.reply(topics(&[]));
    app.reply(counters(5_000, 1));
    assert_eq!(
        app.requests(),
        [
            Request::Counters,
            Request::Partitions,
            Request::Connections,
            Request::Logs,
        ]
    );
    app.reply(counters(6_000, 2));
    assert!(app.event_rows()[0].rate.is_some());
    // Uptime went back: a new process, so no rate across it.
    app.reply(counters(1_000, 3));
    assert_eq!(app.requests()[0], Request::Broker);
    assert_eq!(app.requests().last(), Some(&Request::Topics));
    assert!(app.event_rows()[0].rate.is_none());
    app.reply(broker());
    app.reply(topics(&[]));
    app.link(false);
    assert_eq!(app.requests()[0], Request::Broker);
    assert_eq!(app.requests().last(), Some(&Request::Topics));
    assert!(screen(&mut app).contains("lost"));
}

#[test]
fn keys_switch_screens_and_keep_selections_in_range() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    assert_eq!(app.screen(), Screen::Broker);
    app.key(Key::Tab);
    assert_eq!(app.screen(), Screen::Partitions);
    app.key(Key::BackTab);
    app.key(Key::BackTab);
    assert_eq!(app.screen(), Screen::Principals);
    app.key(Key::Char('9'));
    assert_eq!(app.screen(), Screen::Principals);
    app.key(Key::Char('2'));
    app.key(Key::PageDown);
    assert_eq!(app.partition_table.selected(), Some(2));
    app.key(Key::Char('k'));
    assert_eq!(app.partition_table.selected(), Some(1));
    app.key(Key::Home);
    assert_eq!(app.partition_table.selected(), Some(0));
    assert_eq!(app.key(Key::Char('r')), Action::Refresh);
    assert_eq!(app.key(Key::Esc), Action::Quit);
    app.failed("no reply in 5 s");
    assert!(screen(&mut app).contains("no reply in 5 s"));
    app.reply(partitions(1, 1));
    assert!(!screen(&mut app).contains("no reply"));
}

#[test]
fn mouse_picks_tabs_rows_and_panes() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.reply(partitions(1, 1));
    app.reply(counters(1_000, 10));
    screen(&mut app);
    // " 1 Broker │ 2 Partitions ": the divider is column 10.
    app.mouse(Mouse::Click, 10, 0);
    assert_eq!(app.screen(), Screen::Broker);
    app.mouse(Mouse::Click, 12, 0);
    assert_eq!(app.screen(), Screen::Partitions);
    screen(&mut app);
    // Row 1 is the border and row 2 the header; three rows follow.
    app.mouse(Mouse::Click, 3, 5);
    assert_eq!(app.partition_table.selected(), Some(2));
    app.mouse(Mouse::Click, 3, 6);
    app.mouse(Mouse::Click, 3, 2);
    assert_eq!(app.partition_table.selected(), Some(2));
    app.mouse(Mouse::ScrollUp, 3, 6);
    assert_eq!(app.partition_table.selected(), Some(1));
    app.key(Key::Char('5'));
    screen(&mut app);
    // The thread list is 28 columns wide; events fill the rest.
    app.mouse(Mouse::Click, 40, 3);
    assert_eq!(app.focus, Pane::Detail);
    app.mouse(Mouse::ScrollDown, 40, 3);
    assert_eq!(app.event_table.selected(), Some(1));
    app.mouse(Mouse::Click, 2, 4);
    assert_eq!(
        (app.focus, app.thread_table.selected()),
        (Pane::List, Some(1))
    );
}

#[test]
fn broker_screen_summarizes_the_cluster_and_key_counters() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.reply(counters(1_000, 1));
    app.reply(partitions(1_000, 1));
    let text = screen(&mut app);
    for expected in [
        "broker-a connecting",
        "Admin          ipc://@admin",
        "? of 64",
        "00:00:01",
        "broker-b",
        "this broker",
        "Disk writes",
        "4.00 KiB",
        "Shards silent",
    ] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
    app.reply(Reply::Connections(Connections {
        brokers: vec![(B, true), (C, false)],
        clients: 3,
        clock_paused: true,
        clock_offsets: vec![(B, -3_600_000)],
    }));
    let text = screen(&mut app);
    for expected in ["3 of 64", "up", "down", "paused", "-3600000 ms"] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
}

/// Partition 0 is led here with one follower behind; partition 1 follows
/// broker-b and is behind its commit.
#[test]
fn replication_shows_who_is_behind_as_known_here() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    let mut led = status(0, 100, A);
    led.accepted = 110;
    led.written = 105;
    led.durable = 104;
    led.followers = vec![(B, 110), (C, 97)];
    let mut follows = status(1, 50, B);
    follows.leader_commit = 58;
    let mut electing = status(2, 0, A);
    electing.state = PartitionState::Electing;
    app.reply(Reply::Partitions(Partitions {
        uptime_ms: 1,
        topics: 0,
        missing_shards: 0,
        rows: vec![led.clone(), follows.clone(), electing.clone()],
    }));
    let behind = |status, broker| app.facts.behind(status, broker);
    assert_eq!(behind(&led, A), Behind::Leader);
    assert_eq!(behind(&led, B), Behind::Ops(0));
    assert_eq!(behind(&led, C), Behind::Ops(13));
    assert_eq!(behind(&follows, A), Behind::Ops(8));
    assert_eq!(behind(&follows, B), Behind::Leader);
    assert_eq!(behind(&follows, C), Behind::Unknown);
    assert_eq!(behind(&electing, A), Behind::Unknown);
    app.key(Key::Char('3'));
    let text = screen(&mut app);
    for expected in [
        "leader", "follower", "electing", "13", "105", "104", "Links", "Repairs",
    ] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
}

fn log(next_offset: u64, groups: Vec<GroupStatus>, cursors: Vec<GroupCursor>) -> PartitionLog {
    PartitionLog {
        first_offset: 0,
        next_offset,
        producers: 1,
        retention_age_millis: NonZeroU64::new(7 * 86_400_000),
        retention_bytes: None,
        policy_revision: 2,
        segments: 3,
        segment_bytes: 3 << 26,
        dedup_entries: 1_200,
        dedup_limit: NonZeroU64::new(100_000),
        groups,
        cursors,
    }
}

/// Partition 0 coordinates the group; both partitions have its cursors.
fn grouped(uptime_ms: u64, with_logs: bool) -> Reply {
    let mut coordinator = status(0, 10, A);
    let mut source = status(1, 10, B);
    if with_logs {
        coordinator.log = Some(log(
            40,
            vec![GroupStatus {
                id: WORKERS,
                name: "workers".into(),
                revision: 3,
                members: vec![(MEMBER, C)],
            }],
            vec![GroupCursor {
                group: WORKERS,
                member: Some(MEMBER),
                offset: Some(30),
            }],
        ));
        source.log = Some(log(
            5,
            Vec::new(),
            vec![GroupCursor {
                group: WORKERS,
                member: None,
                offset: None,
            }],
        ));
    }
    Reply::Partitions(Partitions {
        uptime_ms,
        topics: 0,
        missing_shards: 0,
        rows: vec![coordinator, source],
    })
}

#[test]
fn groups_join_plans_and_cursors_and_survive_a_busy_journal() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.key(Key::Char('4'));
    assert!(screen(&mut app).contains("Groups (none)"));
    app.reply(grouped(1_000, true));
    // A busy journal answers without its log; the last one stays.
    app.reply(grouped(2_000, false));
    let groups = app.facts.group_rows();
    assert_eq!(groups.len(), 1);
    let group = &groups[0];
    assert_eq!(group.label, "orders/workers");
    assert_eq!(group.cursors.len(), 2);
    assert_eq!(group.lag(), 10);
    let text = screen(&mut app);
    for expected in [
        "orders/workers",
        "plan revision 3",
        &MEMBER.to_string(),
        "orders/0",
        "orders/1",
        "none",
        "Groups",
    ] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
    // A restarted broker's logs are not carried over.
    app.reply(grouped(10, false));
    assert!(app.facts.group_rows().is_empty());
    app.key(Key::Char('l'));
    app.key(Key::Down);
    assert_eq!(app.cursor_table.selected(), Some(0));
}

#[test]
fn partitions_show_storage_and_limits() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.reply(grouped(1_000, true));
    app.key(Key::Char('2'));
    let text = screen(&mut app);
    for expected in [
        "Segs",
        "192 MiB",
        "1.20%",
        "retention age 7d (revision 2)  dedup 1,200 of 100,000",
    ] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
}

/// A single broker replicates nothing: no Replication tab, and the tabs
/// after it move up.
#[test]
fn a_single_broker_has_no_replication_screen() {
    let mut app = App::new("ipc://@admin");
    app.key(Key::Char('3'));
    assert_eq!(app.screen(), Screen::Replication);
    let mut single = broker();
    if let Reply::Broker(facts) = &mut single {
        facts.brokers.truncate(1);
    }
    app.reply(single);
    assert_eq!(app.screen(), Screen::Partitions);
    app.key(Key::Char('3'));
    assert_eq!(app.screen(), Screen::Groups);
    app.key(Key::Tab);
    app.key(Key::Tab);
    assert_eq!(app.screen(), Screen::Logs);
    app.key(Key::Tab);
    assert_eq!(app.screen(), Screen::Topics);
    app.key(Key::Tab);
    app.key(Key::Tab);
    assert_eq!(app.screen(), Screen::Broker);
    app.key(Key::BackTab);
    assert_eq!(app.screen(), Screen::Principals);
    app.key(Key::Char('8'));
    assert_eq!(app.screen(), Screen::Principals);
    app.key(Key::Char('1'));
    app.reply(counters(1_000, 1));
    let text = screen(&mut app);
    for expected in ["3 Groups", "4 Threads", "5 Logs", "Tab/1-7", "I/O errors"] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
    for hidden in ["Replication", "Cluster", "Electing", "Led here", "Replica"] {
        assert!(!text.contains(hidden), "{hidden}:\n{text}");
    }
    app.reply(partitions(1_000, 1));
    app.key(Key::Char('2'));
    let text = screen(&mut app);
    assert!(text.contains("Next offset"), "{text}");
    for hidden in ["Leader", "View"] {
        assert!(!text.contains(hidden), "{hidden}:\n{text}");
    }
}

#[test]
fn logs_show_the_newest_first() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.key(Key::Char('6'));
    assert!(screen(&mut app).contains("Logs (none)"));
    let entry = |uptime_ms, level, message: &str| LogEntry {
        uptime_ms,
        level,
        thread: "ozzy/admin".into(),
        message: message.into(),
    };
    app.reply(Reply::Logs(vec![
        entry(1_000, LogLevel::Info, "alpha"),
        entry(61_000, LogLevel::Error, "omega"),
    ]));
    let text = screen(&mut app);
    for expected in ["00:01:01", "error", "ozzy/admin"] {
        assert!(text.contains(expected), "{expected}:\n{text}");
    }
    assert!(text.find("omega") < text.find("alpha"), "{text}");
    app.key(Key::Down);
    assert_eq!(app.log_table.selected(), Some(1));
}

/// Records per second come from fresh logs only: a busy journal's
/// carried-over log keeps the last rate.
#[test]
fn record_rates_skip_carried_over_logs() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    let at = |uptime_ms, next_offset| {
        let mut status = status(0, 10, A);
        status.log = Some(log(next_offset, Vec::new(), Vec::new()));
        Reply::Partitions(Partitions {
            uptime_ms,
            topics: 0,
            missing_shards: 0,
            rows: vec![status],
        })
    };
    app.reply(at(1_000, 100));
    assert_eq!(app.facts.partition_rows()[0].records, None);
    app.reply(at(3_000, 300));
    assert_eq!(app.facts.partition_rows()[0].records, Some(100.0));
    app.reply(partitions(4_000, 10));
    assert_eq!(app.facts.partition_rows()[0].records, Some(100.0));
    assert!((app.facts.summary().records - 100.0).abs() < f64::EPSILON);
    app.key(Key::Char('2'));
    assert!(screen(&mut app).contains("Records/s"));
}

#[test]
fn groups_are_deleted_only_after_asking() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.key(Key::Char('4'));
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("no group to delete"));
    app.reply(grouped(1_000, true));
    assert_eq!(app.key(Key::Char('d')), Action::None);
    assert!(screen(&mut app).contains("Delete group orders/workers? y deletes"));
    // Any other key cancels, without its usual effect.
    assert_eq!(app.key(Key::Esc), Action::None);
    assert!(!screen(&mut app).contains("Delete group"));
    app.key(Key::Char('d'));
    let delete = Request::DeleteGroup {
        topic: "orders".into(),
        name: "workers".into(),
    };
    assert_eq!(app.key(Key::Char('y')), Action::Command(delete));
    assert!(screen(&mut app).contains("deleting group orders/workers"));
    // No second deletion while one runs.
    app.key(Key::Char('d'));
    assert!(!screen(&mut app).contains("Delete group"));
    app.reply(Reply::GroupDeleted(Some(WORKERS)));
    let deleted = format!("deleted group orders/workers ({WORKERS})");
    assert!(screen(&mut app).contains(&deleted));
    app.key(Key::Char('d'));
    app.key(Key::Char('y'));
    app.command_failed("no reply in 70 s");
    assert!(screen(&mut app).contains("orders/workers: no reply in 70 s"));
}

const EVENTS: TopicId = TopicId::from_bytes([9; 16]);

/// The configured topic and the created topic `events` in each of `states`.
fn topics(states: &[TopicState]) -> Reply {
    let configured = TopicRow {
        id: TopicId::from_bytes([1; 16]),
        name: "orders".into(),
        partitions: 3,
        origin: TopicOrigin::Configured,
        state: TopicState::Ready,
        policy: TopicPolicy::default(),
    };
    let created = states.iter().map(|&state| TopicRow {
        id: EVENTS,
        name: "events".into(),
        partitions: 3,
        origin: TopicOrigin::Created,
        state,
        policy: TopicPolicy {
            retention_age_secs: 60,
            delay_secs: 5,
            delay_entries: 100_000,
            ..TopicPolicy::default()
        },
    });
    Reply::Topics(Topics {
        revision: states.len() as u64,
        max_topics: 4,
        max_partitions: 12,
        rows: std::iter::once(configured).chain(created).collect(),
    })
}

fn type_text(app: &mut App, text: &str) {
    for char in text.chars() {
        assert_eq!(app.key(Key::Char(char)), Action::None);
    }
}

#[test]
fn topics_are_created_from_the_form() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.key(Key::Char('7'));
    assert!(screen(&mut app).contains("Topics (waiting for the broker)"));
    app.key(Key::Char('n'));
    assert!(screen(&mut app).contains("no topics from the broker yet"));
    app.reply(topics(&[]));
    let text = screen(&mut app);
    for shown in ["orders", "configured", "ready", "created: 0 of 4"] {
        assert!(text.contains(shown), "{shown}:\n{text}");
    }
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("topic orders is configured and stays"));

    // The form takes every key: `q` is a letter there.
    app.key(Key::Char('n'));
    assert!(screen(&mut app).contains("New topic"));
    type_text(&mut app, "eventsq");
    app.key(Key::Backspace);
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("a topic needs at least one partition"));
    app.key(Key::Down);
    type_text(&mut app, "x");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("Partitions: not a number"));
    app.key(Key::Backspace);
    type_text(&mut app, "3");
    app.key(Key::Tab);
    type_text(&mut app, "60");
    for _ in 0..3 {
        app.key(Key::Down);
    }
    type_text(&mut app, "5");
    let create = Request::CreateTopic(NewTopic {
        name: "events".into(),
        partitions: 3,
        policy: TopicPolicy {
            retention_age_secs: 60,
            delay_secs: 5,
            delay_entries: 100_000,
            ..TopicPolicy::default()
        },
    });
    assert_eq!(app.key(Key::Enter), Action::Command(create));
    let text = screen(&mut app);
    assert!(text.contains("creating topic events"), "{text}");
    assert!(!text.contains("New topic"), "{text}");
    app.reply(Reply::TopicCreated(EVENTS));
    let created = format!("created topic events ({EVENTS})");
    assert!(screen(&mut app).contains(&created));
    // A new topic changes the broker facts and the topics.
    assert_eq!(app.requests()[0], Request::Broker);
    assert_eq!(app.requests().last(), Some(&Request::Topics));
    app.reply(broker());
    app.reply(topics(&[TopicState::Ready]));
    assert!(!app.requests().contains(&Request::Topics));
    let text = screen(&mut app);
    for shown in ["events", "created: 1 of 4, partitions 3 of 12", "1m", "5s"] {
        assert!(text.contains(shown), "{shown}:\n{text}");
    }
}

#[test]
fn topics_are_deleted_after_asking_and_follow_the_revision() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.reply(topics(&[TopicState::Ready]));
    app.key(Key::Char('7'));
    assert!(!app.requests().contains(&Request::Topics));
    // Topics another console or broker changed ask for the facts and
    // the topics again.
    app.reply(Reply::Partitions(Partitions {
        uptime_ms: 2_000,
        topics: 1,
        missing_shards: 0,
        rows: Vec::new(),
    }));
    assert_eq!(app.requests()[0], Request::Broker);
    assert_eq!(app.requests().last(), Some(&Request::Topics));
    // A change during the refresh that asks again keeps asking: the facts
    // may be older than it.
    app.reply(broker());
    app.reply(Reply::Partitions(Partitions {
        uptime_ms: 3_000,
        topics: 2,
        missing_shards: 0,
        rows: Vec::new(),
    }));
    app.reply(topics(&[TopicState::Ready]));
    assert_eq!(app.requests()[0], Request::Broker);
    app.reply(broker());
    app.reply(topics(&[TopicState::Ready]));
    assert!(!app.requests().contains(&Request::Broker));

    app.key(Key::Down);
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("Delete topic events? y deletes"));
    let delete = Request::DeleteTopic(EVENTS);
    assert_eq!(app.key(Key::Char('y')), Action::Command(delete));
    assert!(screen(&mut app).contains("deleting topic events"));
    app.reply(Reply::TopicDeleted);
    assert!(screen(&mut app).contains("deleted topic events"));
    // A deleted topic leaves the list.
    app.reply(topics(&[]));
    assert!(screen(&mut app).contains("created: 0 of 4"));
    // Esc leaves the form, not the console.
    app.key(Key::Char('n'));
    assert_eq!(app.key(Key::Esc), Action::None);
    assert_eq!(app.key(Key::Esc), Action::Quit);
}

const PUBLIC: &str = "rq:rM>}U?@Lns47E1%kR.o@n%FcmmsL/@{H8]yf7";

fn billing(manage: &str) -> Principal {
    Principal {
        name: "billing".into(),
        keys: vec![PUBLIC.parse().unwrap()],
        read: vec!["invoices.*".parse().unwrap()],
        write: vec!["invoices.eu".parse().unwrap(), "audit".parse().unwrap()],
        manage: vec![manage.parse().unwrap()],
        groups: vec!["Billing-*".parse().unwrap()],
        observe: true,
        ..Principal::default()
    }
}

fn set_billing(manage: &str, replaces: Option<u64>) -> Request {
    Request::SetPrincipal {
        principal: billing(manage),
        replaces,
    }
}

#[test]
fn a_principal_is_set_from_the_form() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    assert!(!app.requests().contains(&Request::Principals));
    // The screen asks for them at once, and no other screen does.
    assert_eq!(app.key(Key::Char('8')), Action::Refresh);
    assert_eq!(app.requests().last(), Some(&Request::Principals));
    assert!(screen(&mut app).contains("Principals (waiting for the broker)"));
    app.reply(Reply::Principals(Vec::new()));
    app.key(Key::Char('e'));
    assert!(screen(&mut app).contains("no principal to change"));

    app.key(Key::Char('n'));
    assert!(screen(&mut app).contains("New principal"));
    type_text(&mut app, "billing");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("a principal needs a key or a password"));
    // A pasted key can bring line ends along.
    app.key(Key::Down);
    app.paste(&format!("{PUBLIC}\n"));
    app.key(Key::Down);
    let fields = [
        "Invoices",
        "invoices.eu, audit",
        "invoices.*",
        "Billing-*",
        "yes",
    ];
    for text in fields {
        app.key(Key::Down);
        type_text(&mut app, text);
    }
    assert_eq!(app.key(Key::Enter), Action::None);
    let text = screen(&mut app);
    assert!(
        text.contains("Read topics Invoices: a topic pattern"),
        "{text}"
    );
    for _ in 0..4 {
        app.key(Key::Up);
    }
    for _ in 0.."Invoices".len() {
        app.key(Key::Backspace);
    }
    type_text(&mut app, "invoices.*");
    let set = set_billing("invoices.*", None);
    assert_eq!(app.key(Key::Enter), Action::Command(set));
    app.reply(Reply::PrincipalSet);
    assert!(screen(&mut app).contains("set principal billing"));
}

#[test]
fn a_principal_is_changed_at_its_version_and_removed_after_asking() {
    let mut app = App::new("ipc://@admin");
    app.reply(broker());
    app.key(Key::Char('8'));
    app.reply(Reply::Principals(vec![PrincipalRow {
        version: 7,
        principal: billing("invoices.*"),
    }]));
    let text = screen(&mut app);
    for shown in [PUBLIC, "invoices.eu audit", "billing (version 7)"] {
        assert!(text.contains(shown), "{shown}:\n{text}");
    }

    // A change keeps what the form does not touch, and names the version.
    app.key(Key::Char('e'));
    assert!(screen(&mut app).contains("Change principal"));
    for _ in 0..5 {
        app.key(Key::Down);
    }
    app.key(Key::Backspace);
    type_text(&mut app, "eu");
    let change = set_billing("invoices.eu", Some(7));
    assert_eq!(app.key(Key::Enter), Action::Command(change));
    // Nothing else starts before the reply.
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("setting principal billing"));
    app.reply(Reply::PrincipalSet);
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("Delete principal billing? y deletes"));
    let remove = Request::RemovePrincipal {
        name: "billing".into(),
        replaces: 7,
    };
    assert_eq!(app.key(Key::Char('y')), Action::Command(remove));
    app.reply(Reply::PrincipalRemoved);
    assert!(screen(&mut app).contains("deleted principal billing"));
}

#[test]
fn a_password_is_typed_unseen_and_kept_until_it_changes() {
    /// The password the form sends, once it changed what `keys` types.
    fn sent(password: Option<&Password>, typed: &str) -> Option<Password> {
        let mut app = App::new("ipc://@admin");
        app.reply(broker());
        app.key(Key::Char('8'));
        let principal = Principal {
            password: password.cloned().map(Box::new),
            ..billing("invoices.*")
        };
        let row = PrincipalRow {
            version: 7,
            principal,
        };
        app.reply(Reply::Principals(vec![row]));
        app.key(Key::Char('e'));
        app.key(Key::Down);
        app.key(Key::Down);
        type_text(&mut app, typed);
        assert!(typed.len() < 2 || !screen(&mut app).contains(typed));
        let Action::Command(Request::SetPrincipal { principal, .. }) = app.key(Key::Enter) else {
            panic!("the form sends no principal");
        };
        principal.password.map(|password| *password)
    }
    let old = Password::of("old one").unwrap();
    assert_eq!(sent(None, ""), None);
    assert_eq!(sent(Some(&old), ""), Some(old.clone()));
    assert_eq!(sent(Some(&old), "-"), None);
    let new = sent(Some(&old), "new one").unwrap();
    assert!(new.matches("new one"));
}

/// The Broker and Replication screens name broker events, so a renamed
/// event must fail here.
#[test]
fn labeled_events_exist() {
    let names = ozzy_telemetry::totals()
        .rows()
        .map(|(name, ..)| name)
        .collect::<Vec<_>>();
    for (event, _) in OVERVIEW.iter().chain(&REPAIRS) {
        assert!(names.contains(event), "{event}");
    }
}
