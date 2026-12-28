use crate::{
    Action, App, Key, Mouse, Screen,
    app::{Pane, Selectable},
    cluster::{Cluster, RECOVERED},
    counters::{OVERVIEW, REPAIRS},
    health::{Severity, problems},
    model::{Behind, CursorRow},
};
use ozzy_proto::{
    ConsumerGroupId, ConsumerMemberId, GroupId, NodeId, TopicId,
    admin::{
        Broker, CheckpointWait, Connections, Counters, EventKind, GroupCursor, GroupStatus,
        LogEntry, LogLevel, PartitionLog, PartitionName, PartitionState, PartitionStatus,
        Partitions, Reply, Request, TopicOrigin, TopicPolicy, TopicRow, TopicState, Topics,
    },
};
use ratatui::{Terminal, backend::TestBackend};
use std::num::NonZeroU64;

pub(crate) const A: NodeId = NodeId::from_bytes([1; 16]);
pub(crate) const B: NodeId = NodeId::from_bytes([2; 16]);
pub(crate) const C: NodeId = NodeId::from_bytes([3; 16]);
pub(crate) const WORKERS: ConsumerGroupId = ConsumerGroupId::from_bytes([7; 16]);
const MEMBER: ConsumerMemberId = ConsumerMemberId::from_bytes([8; 16]);

pub(crate) fn group(index: u8) -> GroupId {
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
        keys: true,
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

pub(crate) fn status(index: u8, committed: u64, leader: NodeId) -> PartitionStatus {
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
        replacing: false,
        rows: vec![status(0, committed, A), status(1, 7, B)],
    })
}

/// Two threads share a name; the second one counts faster.
pub(crate) fn counters(uptime_ms: u64, turns: u64) -> Reply {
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

/// A console of three brokers.
fn console() -> App {
    let brokers = ["broker-a", "broker-b", "broker-c"];
    App::new(brokers.map(|name| (name.to_owned(), format!("ipc://@{name}"))))
}

/// A console of three connected brokers that know each other, on which only
/// the first one's replies matter.
fn connected() -> App {
    let mut app = console();
    for (index, id) in [A, B, C].into_iter().enumerate() {
        app.link(index, true);
        app.reply(index, broker_of(id));
    }
    app
}

/// What broker `id` says it is.
pub(crate) fn broker_of(id: NodeId) -> Reply {
    let mut reply = broker();
    if let Reply::Broker(facts) = &mut reply {
        facts.id = id;
        let named = facts.brokers.iter().find(|(_, broker)| *broker == id);
        facts.name = named.unwrap().0.clone();
    }
    reply
}

/// Turn to `screen` with its digit.
fn show(app: &mut App, screen: Screen) {
    let position = app.screens().iter().position(|one| *one == screen);
    let digit = char::from_digit(position.unwrap() as u32 + 1, 10);
    app.key(Key::Char(digit.unwrap()));
    assert_eq!(app.screen(), screen);
}

fn command(request: Request) -> Action {
    Action::Command(vec![(0, request)])
}

/// Which line of `table` is selected.
fn selected(app: &App, table: Selectable) -> Option<usize> {
    let lines = app.lines(table);
    let key = app.chosen(table)?;
    lines.iter().position(|line| line.key == key)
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

/// What the console finds wrong, as `subject: what`.
fn wrong(app: &App) -> Vec<(Severity, String)> {
    let problems = problems(&app.cluster).into_iter();
    let shown = problems.map(|one| (one.severity, format!("{}: {}", one.subject, one.what)));
    shown.collect()
}

#[test]
fn partitions_show_names_leaders_rates_and_silent_shards() {
    let mut app = console();
    app.link(0, true);
    app.reply(0, broker());
    app.reply(0, partitions(1_000, 10));
    app.reply(0, partitions(3_000, 30));
    assert_eq!(app.key(Key::Char('3')), Action::None);
    let expected = [
        "orders/0",
        "broker-a",
        "orders/1",
        "broker-b",
        "10.0",
        "no answer",
    ];
    assert_shows(&mut app, &expected);
    let silent = "broker-a: 1 shards did not answer within a second";
    assert!(wrong(&app).contains(&(Severity::Warning, silent.into())));
    let rows = app.partitions();
    assert_eq!(rows[0].operations(), Some(10.0));
    assert_eq!(Cluster::leads(&rows, A), 1);
}

#[test]
fn thread_rates_follow_threads_by_name_and_place() {
    let mut app = connected();
    app.reply(0, counters(1_000, 10));
    app.reply(0, counters(2_000, 20));
    show(&mut app, Screen::Counters);
    let facts = |app: &App, thread: usize, zeros: bool| {
        let rows = app.cluster.members[0].facts.event_rows(thread, zeros);
        let rows = rows.iter().map(|row| (row.name.to_owned(), row.rate));
        rows.collect::<Vec<_>>()
    };
    let totals = facts(&app, 0, false);
    let expected = [
        ("shard_turn".to_owned(), Some(30.0)),
        (
            "io_write_bytes".to_owned(),
            Some(3.0 * 13_653.333_333_333_334),
        ),
        ("dedup_live_entries".to_owned(), None),
    ];
    assert_eq!(totals[0], expected[0]);
    assert_eq!(totals[1].0, expected[1].0);
    assert_eq!(totals[2], expected[2]);
    // The second thread of that name.
    app.key(Key::Down);
    app.key(Key::Down);
    assert_eq!(facts(&app, 2, false)[0].1, Some(20.0));
    let expected = [
        "all threads",
        "ozzy/shard/0 #2",
        "exited",
        "40.0 KiB",
        "-2",
        "(zeros hidden)",
    ];
    assert_shows(&mut app, &expected);
    app.key(Key::Char('z'));
    assert_eq!(app.lines(Selectable::Events).len(), 4);
    // The event table keeps its selection inside its rows.
    app.key(Key::Right);
    app.key(Key::End);
    assert_eq!(selected(&app, Selectable::Events), Some(3));
    app.key(Key::Char('z'));
    screen(&mut app);
    assert_eq!(selected(&app, Selectable::Events), Some(2));
    // Another broker has its own counters.
    app.key(Key::Char('b'));
    assert_eq!(app.lines(Selectable::Events), []);
    assert_shows(&mut app, &["broker-b"]);
}

#[test]
fn restarts_and_lost_links_ask_for_broker_facts_again() {
    let mut app = console();
    let usual = [
        Request::Counters,
        Request::Partitions,
        Request::Connections,
        Request::Devices,
        Request::Logs,
    ];
    let first = std::iter::once(Request::Broker).chain(usual.clone());
    let first: Vec<_> = first.chain([Request::Topics]).collect();
    assert_eq!(app.requests(0), first);
    app.link(0, false);
    assert_shows(&mut app, &["connecting", "0 of 3 brokers"]);
    app.link(0, true);
    app.reply(0, broker());
    app.reply(0, topics(&[]));
    app.reply(0, counters(5_000, 1));
    assert_eq!(app.requests(0), usual);
    // The others still have everything to tell.
    assert_eq!(app.requests(1), first);
    app.reply(0, counters(6_000, 2));
    let rate = |app: &App| {
        app.cluster.members[0]
            .facts
            .counter("shard_turn")
            .unwrap()
            .1
    };
    assert!(rate(&app).is_some());
    // Uptime went back: a new process, so no rate across it.
    app.reply(0, counters(1_000, 3));
    assert_eq!(app.requests(0), first);
    assert!(rate(&app).is_none());
    app.reply(0, broker());
    app.reply(0, topics(&[]));
    app.link(0, false);
    assert_eq!(app.requests(0), first);
    let gone = ["gone from ipc://@broker-a", "gone, as last seen"];
    assert_shows(&mut app, &gone);
    // Of the numbers only that it leads no partition is still true.
    let lines = app.lines(Selectable::Brokers);
    let known = lines[0]
        .values
        .iter()
        .filter(|value| !value.text.is_empty());
    let known: Vec<_> = known.map(|value| value.text.to_string()).collect();
    let id = "01010101-0101-0101-0101-010101010101";
    assert_eq!(known, ["broker-a", "gone", "0", id]);
}

#[test]
fn keys_switch_screens_and_keep_selections_in_range() {
    let mut app = connected();
    assert_eq!(app.screen(), Screen::Overview);
    app.key(Key::Tab);
    assert_eq!(app.screen(), Screen::Topics);
    app.key(Key::BackTab);
    app.key(Key::BackTab);
    assert_eq!(app.screen(), Screen::Counters);
    app.key(Key::Char('9'));
    assert_eq!(app.screen(), Screen::Counters);
    show(&mut app, Screen::Partitions);
    screen(&mut app);
    app.key(Key::PageDown);
    assert_eq!(selected(&app, Selectable::Partitions), Some(2));
    app.key(Key::Char('k'));
    assert_eq!(selected(&app, Selectable::Partitions), Some(1));
    app.key(Key::Home);
    assert_eq!(selected(&app, Selectable::Partitions), Some(0));
    assert_eq!(app.key(Key::Char('r')), Action::Refresh);
    // The next key only closes the help.
    app.key(Key::Char('?'));
    assert_shows(
        &mut app,
        &["any key closes this", "sort by the next column"],
    );
    assert_eq!(app.key(Key::Char('q')), Action::None);
    assert!(!screen(&mut app).contains("any key closes this"));
    assert_eq!(app.key(Key::Char('q')), Action::Quit);
}

/// One request that fails at each refresh keeps its message up between the
/// replies to the others.
#[test]
fn a_failure_shows_until_a_whole_refresh_went_well() {
    let mut app = connected();
    app.failed(1, "no reply in 5 s");
    for _ in 1..RECOVERED {
        assert_shows(&mut app, &["broker-b: no reply in 5 s"]);
        app.reply(1, partitions(1, 1));
    }
    app.reply(1, partitions(1, 1));
    assert!(!screen(&mut app).contains("no reply"));
}

#[test]
fn a_filter_narrows_a_table_and_titles_sort_it() {
    let mut app = connected();
    app.reply(0, partitions(1, 1));
    show(&mut app, Screen::Partitions);
    app.key(Key::Char('/'));
    // Letters go into the filter, also those that are keys.
    type_text(&mut app, "ORDERS/2");
    assert_eq!(app.lines(Selectable::Partitions).len(), 1);
    assert_shows(&mut app, &["(1 of 3)", "Enter keeps it"]);
    app.key(Key::Enter);
    assert_eq!(app.lines(Selectable::Partitions).len(), 1);
    // Esc shows all. Once more, from habit, does nothing.
    assert_eq!(app.key(Key::Esc), Action::None);
    assert_eq!(app.key(Key::Esc), Action::None);
    assert_eq!(app.lines(Selectable::Partitions).len(), 3);
    let order = |app: &App| {
        let lines = app.lines(Selectable::Partitions);
        let labels = lines.iter().map(|line| line.values[0].text.to_string());
        labels.collect::<Vec<_>>()
    };
    app.key(Key::Char('s'));
    app.key(Key::Char('S'));
    assert_eq!(order(&app), ["orders/2", "orders/1", "orders/0"]);
    screen(&mut app);
    // Row 1 is the border, row 2 the titles.
    app.mouse(Mouse::Click, 3, 2);
    assert_eq!(order(&app), ["orders/0", "orders/1", "orders/2"]);
}

#[test]
fn enter_goes_from_a_line_to_more_about_it() {
    let mut app = connected();
    app.reply(0, topics(&[TopicState::Ready]));
    app.reply(0, partitions(1, 1));
    show(&mut app, Screen::Topics);
    app.key(Key::Enter);
    assert_eq!(app.screen(), Screen::Partitions);
    assert_eq!(app.lines(Selectable::Partitions).len(), 3);
    assert_shows(&mut app, &["/orders/ (3 of 3)"]);
    // A problem leads to the screen that shows it.
    app.link(2, false);
    let mut electing = status(0, 1, A);
    electing.state = PartitionState::Electing;
    app.reply(0, reported(vec![electing]));
    show(&mut app, Screen::Overview);
    assert_shows(&mut app, &["no leader", "(Enter: Replication)"]);
    app.key(Key::Enter);
    assert_eq!(app.screen(), Screen::Replication);
}

fn reported(rows: Vec<PartitionStatus>) -> Reply {
    Reply::Partitions(Partitions {
        uptime_ms: 1_000,
        topics: 0,
        missing_shards: 0,
        replacing: false,
        rows,
    })
}

#[test]
fn mouse_picks_tabs_rows_and_panes() {
    let mut app = connected();
    app.reply(0, partitions(1, 1));
    app.reply(0, counters(1_000, 10));
    screen(&mut app);
    // " 1 Overview | 2 Topics ": the divider is column 12.
    app.mouse(Mouse::Click, 12, 0);
    assert_eq!(app.screen(), Screen::Overview);
    app.mouse(Mouse::Click, 25, 0);
    assert_eq!(app.screen(), Screen::Partitions);
    screen(&mut app);
    // Row 1 is the border and row 2 the header; three rows follow.
    app.mouse(Mouse::Click, 3, 5);
    assert_eq!(selected(&app, Selectable::Partitions), Some(2));
    app.mouse(Mouse::Click, 3, 6);
    assert_eq!(selected(&app, Selectable::Partitions), Some(2));
    app.mouse(Mouse::ScrollUp, 3, 6);
    assert_eq!(selected(&app, Selectable::Partitions), Some(1));
    show(&mut app, Screen::Counters);
    screen(&mut app);
    // The thread list is 28 columns wide; events fill the rest.
    app.mouse(Mouse::Click, 40, 3);
    assert_eq!(app.focus, Pane::Second);
    app.mouse(Mouse::ScrollDown, 40, 3);
    assert_eq!(selected(&app, Selectable::Events), Some(1));
    app.mouse(Mouse::Click, 2, 4);
    assert_eq!(app.focus, Pane::First);
    assert_eq!(selected(&app, Selectable::Threads), Some(1));
}

#[test]
fn the_overview_shows_every_broker_and_what_is_wrong() {
    let mut app = connected();
    assert_shows(&mut app, &["3 of 3 brokers", "nothing wrong"]);
    app.reply(0, counters(1_000, 1));
    app.reply(0, reported(vec![status(0, 1, A), status(1, 1, B)]));
    let expected = [
        "broker-c",
        "ipc://@broker-a",
        "00:00:01",
        "2 of 2",
        "Disk writes",
        "4.00 KiB",
        "Records/s",
    ];
    assert_shows(&mut app, &expected);
    app.reply(
        0,
        Reply::Connections(Connections {
            brokers: vec![(B, true), (C, false)],
            clients: 60,
            clock_paused: true,
            clock_offsets: vec![(B, -3_600_000)],
        }),
    );
    app.link(1, false);
    let expected = [
        (
            Severity::Warning,
            "broker-a: no link to broker-c".to_owned(),
        ),
        (
            Severity::Warning,
            "broker-a: its clock and the others' disagree -3600000 ms".to_owned(),
        ),
        (Severity::Warning, "broker-a: 60 of 64 clients".to_owned()),
        (
            Severity::Warning,
            "broker-b: gone from ipc://@broker-b".to_owned(),
        ),
    ];
    assert_eq!(wrong(&app), expected);
    let expected = [
        "60 of 64",
        "paused -3600000 ms",
        "2 of 3 brokers",
        "4 wrong",
    ];
    assert_shows(&mut app, &expected);
    // The facts are those of the broker chosen in the table.
    app.key(Key::Right);
    app.key(Key::End);
    assert_shows(&mut app, &["ipc://@broker-c"]);
}

/// What the replicas say in turn is what an operator should hear about.
#[test]
fn problems_come_from_every_broker_together() {
    let mut app = connected();
    // Two of three brokers elect; the third still follows the old leader.
    let mut electing = status(0, 5, A);
    electing.state = PartitionState::Electing;
    electing.view = 2;
    app.reply(0, reported(vec![electing.clone()]));
    app.reply(1, reported(vec![electing]));
    let leaderless = (Severity::Critical, "orders/0: no leader".to_owned());
    assert_eq!(wrong(&app), [leaderless]);
    // One replica alone that elects is no outage.
    app.reply(1, reported(vec![status(0, 5, B)]));
    assert_eq!(wrong(&app), []);
    // A follower far behind has no such partner, whoever says so.
    let mut led = status(0, 5_000, B);
    led.followers = vec![(A, 5_000), (C, 10)];
    app.reply(1, reported(vec![led]));
    let behind = "orders/0: broker-c is far behind";
    assert_eq!(wrong(&app), [(Severity::Warning, behind.to_owned())]);
}

/// Partition 0 is led by broker-a with one follower behind; partition 1
/// follows broker-b and is behind its commit.
#[test]
fn replication_shows_who_is_behind() {
    let mut app = connected();
    let mut led = status(0, 100, A);
    led.accepted = 110;
    led.written = 105;
    led.durable = 104;
    led.followers = vec![(B, 110), (C, 97)];
    let mut follows = status(1, 50, B);
    follows.leader_commit = 58;
    let mut electing = status(2, 0, A);
    electing.state = PartitionState::Electing;
    app.reply(0, reported(vec![led, follows.clone(), electing]));
    let rows = app.partitions();
    let behind = |row: usize| [A, B, C].map(|broker| Cluster::behind(&rows[row], broker));
    let unknown = Behind::Unknown;
    assert_eq!(behind(0), [Behind::Leader, Behind::Ops(0), Behind::Ops(13)]);
    assert_eq!(behind(1), [Behind::Ops(8), Behind::Leader, unknown]);
    assert_eq!(behind(2), [unknown; 3]);
    // Broker-b leads partition 1 and says itself how far the others are.
    let mut leads = status(1, 58, B);
    leads.followers = vec![(A, 51), (C, 58)];
    app.reply(1, reported(vec![leads]));
    let rows = app.partitions();
    let behind = [A, B, C].map(|broker| Cluster::behind(&rows[1], broker));
    assert_eq!(behind, [Behind::Ops(7), Behind::Leader, Behind::Ops(0)]);
    show(&mut app, Screen::Replication);
    let expected = [
        "Copies of orders/0",
        "no answer",
        "electing",
        "13",
        "105",
        "104",
        "Links",
        "Repairs of broker-a",
    ];
    assert_shows(&mut app, &expected);
}

pub(crate) fn log(
    next_offset: u64,
    groups: Vec<GroupStatus>,
    cursors: Vec<GroupCursor>,
) -> PartitionLog {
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
        replacing: false,
        rows: vec![coordinator, source],
    })
}

#[test]
fn groups_join_plans_and_cursors_and_survive_a_busy_journal() {
    let mut app = connected();
    show(&mut app, Screen::Groups);
    app.reply(0, grouped(1_000, true));
    // A busy journal answers without its log; the last one stays.
    app.reply(0, grouped(2_000, false));
    let groups = Cluster::groups(&app.partitions());
    assert_eq!(groups.len(), 1);
    let group = &groups[0];
    assert_eq!(group.label, "orders/workers");
    assert_eq!(group.cursors.len(), 2);
    assert_eq!(group.lag(), 10);
    let member = MEMBER.to_string();
    let expected = [
        "orders/workers",
        "plan revision 3",
        &member,
        "orders/0",
        "orders/1",
        "none",
        "Groups",
    ];
    assert_shows(&mut app, &expected);
    // A restarted broker's logs are not carried over.
    app.reply(0, grouped(10, false));
    assert!(Cluster::groups(&app.partitions()).is_empty());
    app.key(Key::Char('l'));
    app.key(Key::Down);
    assert_eq!(selected(&app, Selectable::Cursors), None);
}

/// The leader's log counts, not a follower's older one.
#[test]
fn groups_come_from_the_leaders() {
    let mut app = connected();
    app.reply(0, grouped(1_000, true));
    let mut leader = status(1, 12, B);
    let cursor = GroupCursor {
        group: WORKERS,
        member: Some(MEMBER),
        offset: Some(3),
    };
    leader.log = Some(log(9, Vec::new(), vec![cursor]));
    app.reply(1, reported(vec![leader]));
    let groups = Cluster::groups(&app.partitions());
    let lags: Vec<_> = groups[0].cursors.iter().map(CursorRow::lag).collect();
    assert_eq!(lags, [Some(10), Some(6)]);
}

#[test]
fn a_group_without_members_or_records_is_a_problem() {
    let mut app = connected();
    let mut row = status(0, 10, A);
    let mut held = log(
        40,
        vec![GroupStatus {
            id: WORKERS,
            name: "workers".into(),
            revision: 3,
            members: Vec::new(),
        }],
        vec![GroupCursor {
            group: WORKERS,
            member: None,
            offset: Some(20),
        }],
    );
    held.first_offset = 25;
    row.log = Some(held);
    app.reply(0, reported(vec![row]));
    let warnings = [
        "group orders/workers: missed 5 records",
        "group orders/workers: no members, and 20 records to read",
    ];
    assert_eq!(
        wrong(&app),
        warnings.map(|what| (Severity::Warning, what.to_owned()))
    );
}

#[test]
fn partitions_show_storage_and_limits() {
    let mut app = connected();
    app.reply(0, grouped(1_000, true));
    show(&mut app, Screen::Partitions);
    let expected = [
        "Segs",
        "192 MiB",
        "1.20%",
        "retention age 7d (revision 2)  dedup 1,200 of 100,000",
    ];
    assert_shows(&mut app, &expected);
}

/// A single broker replicates nothing: no Replication tab, and the tabs
/// after it move up.
#[test]
fn a_single_broker_has_no_replication_screen() {
    let mut app = App::new([("local".to_owned(), "ipc://@admin".to_owned())]);
    app.key(Key::Char('4'));
    assert_eq!(app.screen(), Screen::Replication);
    let mut single = broker();
    if let Reply::Broker(facts) = &mut single {
        facts.brokers.truncate(1);
    }
    app.link(0, true);
    app.reply(0, single);
    assert_eq!(app.screen(), Screen::Partitions);
    app.key(Key::Char('4'));
    assert_eq!(app.screen(), Screen::Groups);
    app.key(Key::Char('8'));
    assert_eq!(app.screen(), Screen::Counters);
    app.key(Key::Char('9'));
    assert_eq!(app.screen(), Screen::Counters);
    app.key(Key::Tab);
    assert_eq!(app.screen(), Screen::Overview);
    app.reply(0, counters(1_000, 1));
    app.reply(0, partitions(1_000, 1));
    let expected = ["4 Groups", "7 Logs", "8 Counters", "I/O errors"];
    assert_shows(&mut app, &expected);
    let text = screen(&mut app);
    for hidden in ["Replication", "Leads", "Replica"] {
        assert!(!text.contains(hidden), "{hidden}:\n{text}");
    }
    app.key(Key::Char('3'));
    let text = screen(&mut app);
    assert!(text.contains("Next offset"), "{text}");
    assert!(!text.contains("Leader"), "{text}");
}

#[test]
fn a_deployment_without_keys_has_no_principals_screen() {
    let mut app = connected();
    show(&mut app, Screen::Principals);
    assert_eq!(app.screen(), Screen::Principals);
    assert!(app.requests(0).contains(&Request::Principals));
    let mut open = broker();
    if let Reply::Broker(facts) = &mut open {
        facts.keys = false;
    }
    app.reply(0, open);
    assert!(!app.requests(0).contains(&Request::Principals));
    show(&mut app, Screen::Overview);
    let expected = ["7 Logs", "8 Counters", "no keys: open to all who reach it"];
    assert_shows(&mut app, &expected);
    assert!(!screen(&mut app).contains("Principals"));
}

#[test]
fn logs_of_every_broker_show_the_newest_first() {
    let mut app = connected();
    show(&mut app, Screen::Logs);
    let entry = |uptime_ms, level, message: &str| LogEntry {
        uptime_ms,
        level,
        thread: "ozzy/admin".into(),
        message: message.into(),
    };
    // Broker-b started long before broker-a.
    app.reply(0, counters(70_000, 1));
    app.reply(1, counters(1_000_000, 1));
    let first = vec![
        entry(1_000, LogLevel::Info, "alpha"),
        entry(61_000, LogLevel::Error, "omega"),
    ];
    app.reply(0, Reply::Logs(first));
    app.reply(
        1,
        Reply::Logs(vec![entry(970_000, LogLevel::Warn, "kappa")]),
    );
    let expected = ["00:00:09", "error", "ozzy/admin", "broker-b", "00:01:09"];
    assert_shows(&mut app, &expected);
    let keys: Vec<_> = (app.lines(Selectable::Logs).iter())
        .map(|line| line.values[4].text.to_string())
        .collect();
    assert_eq!(keys, ["omega", "kappa", "alpha"]);
    // The selection stays with its entry when others arrive.
    app.key(Key::Down);
    app.reply(1, counters(1_050_000, 1));
    let newer = vec![
        entry(970_000, LogLevel::Warn, "kappa"),
        entry(1_049_000, LogLevel::Info, "sigma"),
    ];
    app.reply(1, Reply::Logs(newer));
    let lines = app.lines(Selectable::Logs);
    let chosen = lines[selected(&app, Selectable::Logs).unwrap()].clone();
    assert_eq!(chosen.values[4].text, "kappa");
    let error = "broker-a: logged an error: omega";
    assert_eq!(wrong(&app), [(Severity::Warning, error.to_owned())]);
}

/// Records per second come from fresh logs only: a busy journal's
/// carried-over log keeps the last rate.
#[test]
fn record_rates_skip_carried_over_logs() {
    let mut app = connected();
    let at = |uptime_ms, next_offset| {
        let mut status = status(0, 10, A);
        status.log = Some(log(next_offset, Vec::new(), Vec::new()));
        Reply::Partitions(Partitions {
            uptime_ms,
            topics: 0,
            missing_shards: 0,
            replacing: false,
            rows: vec![status],
        })
    };
    let records = |app: &App| app.partitions()[0].records();
    app.reply(0, at(1_000, 100));
    assert_eq!(records(&app), None);
    app.reply(0, at(3_000, 300));
    assert_eq!(records(&app), Some(100.0));
    app.reply(0, partitions(4_000, 10));
    assert_eq!(records(&app), Some(100.0));
}

/// A command goes to a connected broker, the selected one if it is.
#[test]
fn groups_are_deleted_only_after_asking() {
    let mut app = connected();
    show(&mut app, Screen::Groups);
    app.key(Key::Char('d'));
    assert_shows(&mut app, &["no group to delete"]);
    app.reply(0, grouped(1_000, true));
    assert_eq!(app.key(Key::Char('d')), Action::None);
    let question = "Delete group orders/workers? y deletes, any other key cancels";
    assert_shows(&mut app, &[question]);
    // Any other key cancels, without its usual effect.
    assert_eq!(app.key(Key::Esc), Action::None);
    assert!(!screen(&mut app).contains("Delete group"));
    app.key(Key::Char('d'));
    let delete = Request::DeleteGroup {
        topic: "orders".into(),
        name: "workers".into(),
    };
    assert_eq!(app.key(Key::Char('y')), command(delete.clone()));
    assert_shows(&mut app, &["deleting group orders/workers"]);
    // No second deletion while one runs.
    app.key(Key::Char('d'));
    assert!(!screen(&mut app).contains("Delete group"));
    app.command_reply(Reply::GroupDeleted(Some(WORKERS)));
    let deleted = "deleted group orders/workers";
    assert_shows(&mut app, &[deleted]);
    // It is gone on another screen, also after a return.
    let groups = app.screen;
    app.key(Key::Tab);
    assert!(!screen(&mut app).contains(deleted));
    while app.screen != groups {
        app.key(Key::Tab);
    }
    assert!(!screen(&mut app).contains(deleted));
    app.key(Key::Char('b'));
    app.link(1, false);
    app.key(Key::Char('d'));
    assert_eq!(app.key(Key::Char('y')), command(delete));
    app.command_failed("no reply in 70 s");
    assert_shows(&mut app, &["orders/workers: no reply in 70 s"]);
}

const EVENTS: TopicId = TopicId::from_bytes([9; 16]);

/// The configured topic and the created topic `events` in each of `states`.
pub(crate) fn topics(states: &[TopicState]) -> Reply {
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

/// The Overview and Replication screens name broker events, so a renamed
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

mod clients;
mod devices;
mod forms;
mod health;
mod leaders;
#[cfg(feature = "terminal")]
mod metrics;
mod records;
mod times;
