//! Leaders moved from the console.

use super::*;
use crate::leaders::Leaders;
use ozzy_proto::admin::RefusalKind;
use std::collections::BTreeSet;

/// `status` of a partition as its leader reports it, with both followers up
/// to date.
fn led(index: u8, leader: NodeId) -> PartitionStatus {
    let others = [A, B, C].into_iter().filter(|id| *id != leader);
    PartitionStatus {
        followers: others.map(|id| (id, 10)).collect(),
        ..status(index, 10, leader)
    }
}

fn links(up: impl Fn(NodeId) -> bool) -> Reply {
    Reply::Connections(Connections {
        brokers: [A, B, C].map(|id| (id, up(id))).to_vec(),
        clients: 0,
        clock_paused: false,
        clock_offsets: Vec::new(),
    })
}

fn of(rows: Vec<PartitionStatus>) -> Reply {
    Reply::Partitions(Partitions {
        uptime_ms: 1,
        topics: 0,
        missing_shards: 0,
        replacing: false,
        rows,
    })
}

/// Broker A leads all three partitions of `orders`.
fn uneven() -> App {
    let mut app = connected();
    app.reply(0, links(|_| true));
    app.reply(0, of(vec![led(0, A), led(1, A), led(2, A)]));
    app
}

/// A broker that lost stores says how far it is, until it votes in every
/// partition.
#[test]
fn a_replacement_is_a_problem_until_every_copy_votes() {
    let mut app = connected();
    app.reply(0, links(|_| true));
    app.reply(0, of(vec![led(0, A), led(1, A)]));
    assert_eq!(wrong(&app), []);
    let recovering = |index| PartitionStatus {
        state: PartitionState::Electing,
        ..status(index, 0, A)
    };
    let mut replacing = |rows, replacing| {
        let Reply::Partitions(partitions) = of(rows) else {
            panic!("partitions reply expected");
        };
        let partitions = Partitions {
            replacing,
            ..partitions
        };
        app.reply(1, Reply::Partitions(partitions));
        wrong(&app)
    };
    let left = |left| {
        let what = format!("broker-b: lost stores; {left} of 2 partitions do not vote yet");
        [(Severity::Warning, what)]
    };
    assert_eq!(replacing(vec![recovering(0), recovering(1)], true), left(2));
    assert_eq!(
        replacing(vec![status(0, 10, A), recovering(1)], true),
        left(1)
    );
    assert_eq!(
        replacing(vec![status(0, 10, A), status(1, 10, A)], false),
        []
    );
}

fn moving(index: u8, to: NodeId) -> (usize, Request) {
    let group = group(index);
    (0, Request::MoveLeader { group, to })
}

#[test]
fn a_leader_moves_to_the_broker_that_leads_least() {
    let mut app = uneven();
    app.reply(1, of(vec![led(1, B)]));
    app.reply(0, of(vec![led(0, A), led(2, A)]));
    show(&mut app, Screen::Partitions);
    app.key(Key::Char('m'));
    let question = "Have broker-c lead orders/0? y moves it, m takes broker-b";
    assert_shows(&mut app, &[question]);
    app.key(Key::Char('m'));
    let question = "Have broker-b lead orders/0? y moves it, m takes broker-c";
    assert_shows(&mut app, &[question]);
    app.key(Key::Char('m'));
    let moved = Action::Command(vec![moving(0, C)]);
    assert_eq!(app.key(Key::Char('y')), moved);
    assert_shows(&mut app, &["moving the leader of orders/0 to broker-c"]);
    app.reply(0, Reply::LeaderMoving);
    assert_shows(&mut app, &["moved the leader of orders/0 to broker-c"]);
    // The leader is asked, whichever broker is selected.
    app.key(Key::Down);
    app.key(Key::Char('m'));
    let asked = app.key(Key::Char('y'));
    let group = group(1);
    let to = Request::MoveLeader { group, to: C };
    assert_eq!(asked, Action::Command(vec![(1, to)]));
}

#[test]
fn a_copy_that_is_late_or_cut_off_does_not_lead() {
    let mut app = uneven();
    let mut late = led(0, A);
    late.accepted = 5_000;
    late.followers = vec![(B, 10), (C, 5_000)];
    app.reply(0, of(vec![late]));
    show(&mut app, Screen::Replication);
    app.key(Key::Char('m'));
    assert_shows(
        &mut app,
        &["Have broker-c lead orders/0? y moves it, any other"],
    );
    app.key(Key::Esc);
    app.reply(0, links(|id| id != C));
    app.key(Key::Char('m'));
    assert_shows(&mut app, &["no other broker can lead orders/0 now"]);
}

#[test]
fn a_broker_is_drained_and_the_leaders_spread_again() {
    let mut app = uneven();
    app.key(Key::Right);
    app.key(Key::Char('m'));
    let question = "Have other brokers lead the 3 partitions of broker-a? y moves them";
    assert_shows(&mut app, &[question]);
    let moved = [moving(0, B), moving(1, C), moving(2, B)];
    assert_eq!(app.key(Key::Char('y')), Action::Command(moved.to_vec()));
    // It goes on after a refusal, and says how many there were.
    app.reply(0, Reply::LeaderMoving);
    app.reply(0, Reply::LeaderMoving);
    assert_shows(
        &mut app,
        &["moving the leaders of 3 partitions off broker-a"],
    );
    app.command_failed("no reply in 70 s");
    assert_shows(&mut app, &["off broker-a: no reply in 70 s"]);

    app.key(Key::Char('M'));
    assert_shows(
        &mut app,
        &["Spread the leaders evenly? y moves those of 2 partitions"],
    );
    let Action::Command(moved) = app.key(Key::Char('y')) else {
        panic!("nothing moves");
    };
    let to = moved.iter().map(|(_, request)| match request {
        Request::MoveLeader { to, .. } => *to,
        other => panic!("{other:?}"),
    });
    assert_eq!(to.collect::<BTreeSet<_>>(), [B, C].into());
    app.command_reply(Reply::refused(
        RefusalKind::Busy,
        "the target is not connected",
    ));
    app.command_reply(Reply::refused(RefusalKind::Failed, "something else"));
    let refused = "2 refused, the first: the target is not connected";
    assert_shows(&mut app, &[refused]);
    // An idle broker writes 0 records, not -0.
    assert!(!screen(&mut app).contains("-0 "));

    app.key(Key::Down);
    app.key(Key::Char('m'));
    assert_shows(&mut app, &["broker-b leads nothing"]);
    app.reply(0, of(vec![led(0, A)]));
    app.reply(1, of(vec![led(1, B)]));
    app.reply(2, of(vec![led(2, C)]));
    app.key(Key::Char('M'));
    assert_shows(&mut app, &["the leaders are spread evenly"]);
}

/// A broker without leaders is no even spread, whatever keeps it from them.
#[test]
fn an_uneven_spread_that_cannot_change_says_why() {
    let mut app = uneven();
    let behind = |index| PartitionStatus {
        accepted: 5_000,
        followers: vec![(B, 10), (C, 4_100)],
        ..led(index, A)
    };
    let why = |app: &mut App| {
        app.key(Key::Char('M'));
        let shown = "broker-b leads 0 partitions and broker-a 3, and cannot lead more now";
        assert_shows(app, &[shown]);
        let (_, why) = Leaders::new(&app.cluster).uneven(&app.cluster).unwrap();
        why
    };
    let all = "orders/0, orders/1, orders/2";
    app.reply(0, links(|id| id != C));
    app.reply(0, of(vec![behind(0), behind(1), behind(2)]));
    let late = format!("its copies of {all} are 1,000 operations behind or more");
    assert_eq!(why(&mut app), late);
    app.reply(0, links(|id| id == A));
    assert_eq!(
        why(&mut app),
        format!("it has no link to the leader of {all}")
    );
    // Only the leader hands a partition over.
    app.reply(1, of([0, 1, 2].map(|index| status(index, 10, A)).to_vec()));
    app.link(0, false);
    assert_eq!(
        why(&mut app),
        format!("the leader of {all} is not connected here")
    );
    // It is back, but its shards do not answer.
    app.reply(0, of(Vec::new()));
    assert_eq!(why(&mut app), format!("nobody says who leads {all}"));
}

/// A follower names the leader, but not how far the others are.
#[test]
fn a_leader_that_does_not_say_so_is_unknown() {
    let mut app = uneven();
    app.reply(0, of(Vec::new()));
    app.reply(1, of(vec![led(1, B), status(2, 10, A)]));
    app.reply(2, of(vec![led(0, C)]));
    app.key(Key::Char('M'));
    assert_shows(&mut app, &["nobody says who leads orders/2 now"]);
    app.key(Key::Right);
    app.key(Key::Char('m'));
    assert_shows(&mut app, &["nobody says who leads orders/2 now"]);
    // What it is known to lead can move meanwhile.
    app.reply(0, of(vec![led(0, A)]));
    app.reply(2, of(Vec::new()));
    app.key(Key::Char('m'));
    let question = "lead the 1 partition of broker-a? All but orders/2, which stay.";
    assert_shows(&mut app, &[question]);
    app.key(Key::Esc);
    // One that broker-c may lead is not its own.
    app.reply(0, of(Vec::new()));
    app.reply(1, of(vec![led(1, B), status(0, 10, C), status(2, 10, C)]));
    app.key(Key::Char('m'));
    assert_shows(&mut app, &["broker-a leads nothing"]);
}
