//! Commands against brokers that say what a test has them say.

use super::{Brokers, Command};
use crate::tests::{A, B, C, WORKERS, broker_of, counters, group, log, status, topics};
use omq_tokio::{Message, Options, SocketType};
use ozzy_proto::{
    NodeId,
    admin::{
        Connections, GroupCursor, GroupStatus, PartitionState, PartitionStatus, Partitions,
        RefusalKind, Reply, Request, decode_request, encode_reply,
    },
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

/// Answer admin requests at `endpoint` with what `says` returns, or not at all
/// where it returns nothing.
pub(super) async fn pretend(
    context: &ozzy::Context,
    endpoint: &str,
    mut says: impl FnMut(Request) -> Option<Reply> + Send + 'static,
) {
    let options = Options::default().identity(endpoint.to_owned());
    let socket = context.socket(SocketType::Peer, options.router_mandatory(true));
    socket.bind(endpoint).await.unwrap();
    let socket = socket.identity_routing().unwrap();
    tokio::spawn(async move {
        while let Ok((asker, message)) = socket.recv_from().await {
            let frame = message.iter().next().unwrap();
            let (id, request) = decode_request(&frame).unwrap();
            if let Some(reply) = says(request) {
                let reply = encode_reply(id, &reply).unwrap();
                socket.try_send_to(&asker, Message::from(reply)).unwrap();
            }
        }
    });
}

/// What broker `id` says to `request`. Its three shards have a partition each;
/// those that are not in `rows` did not answer.
pub(super) fn asked(id: NodeId, rows: Vec<PartitionStatus>, request: &Request) -> Reply {
    match request {
        Request::Broker => broker_of(id),
        Request::Counters => counters(1_000, 1),
        Request::Partitions => Reply::Partitions(Partitions {
            uptime_ms: 1_000,
            topics: 0,
            missing_shards: 3 - rows.len() as u32,
            replacing: false,
            rows,
        }),
        Request::Connections => Reply::Connections(Connections {
            brokers: [A, B, C].map(|id| (id, true)).to_vec(),
            clients: 0,
            clock_paused: false,
            clock_offsets: Vec::new(),
        }),
        Request::Devices => Reply::Devices(Vec::new()),
        Request::Logs => Reply::Logs(Vec::new()),
        Request::Topics => topics(&[]),
        other => Reply::refused(
            RefusalKind::Invalid,
            format!("unexpected request {other:?}"),
        ),
    }
}

/// What three brokers say about the partitions 0 to 2 of `orders`.
#[derive(Debug, Default)]
struct State {
    /// Who leads each. Nobody does during an election.
    leaders: [Option<NodeId>; 3],
    /// Brokers and their partitions whose shard does not answer.
    silent: Vec<(NodeId, u8)>,
    /// The broker whose copies are far behind.
    late: Option<NodeId>,
    /// The partition whose leader does not hand it over.
    kept: Option<u8>,
    /// The broker and its partition whose journal is too busy to show its
    /// records.
    busy: Option<(NodeId, u8)>,
}

const KEPT: &str = "the other brokers still copy this partition";

impl State {
    fn answer(&mut self, id: NodeId, request: &Request) -> Reply {
        let Request::MoveLeader { group: moved, to } = request else {
            let rows = (0..3).filter(|index| !self.silent.contains(&(id, *index)));
            return asked(id, rows.map(|index| self.row(id, index)).collect(), request);
        };
        let index = (0..3).find(|index| group(*index) == *moved).unwrap();
        assert_eq!(self.leaders[usize::from(index)], Some(id));
        if self.kept == Some(index) {
            return Reply::refused(RefusalKind::Invalid, KEPT);
        }
        self.leaders[usize::from(index)] = Some(*to);
        Reply::LeaderMoving
    }

    /// Partition `index` as broker `id` has it. Group `workers` has ten
    /// records left to do on each.
    fn row(&self, id: NodeId, index: u8) -> PartitionStatus {
        let leader = self.leaders[usize::from(index)];
        let mut row = status(index, 5_000, leader.unwrap_or(id));
        if leader.is_none() {
            (row.state, row.leader) = (PartitionState::Electing, None);
        }
        if leader == Some(id) {
            let others = [A, B, C].into_iter().filter(|other| *other != id);
            let behind = |other| if self.late == Some(other) { 4_000 } else { 0 };
            row.followers = others.map(|one| (one, 5_000 - behind(one))).collect();
        }
        let workers = GroupStatus {
            id: WORKERS,
            name: "workers".into(),
            revision: 1,
            members: Vec::new(),
        };
        let (mut next, mut read) = (40, 30);
        if self.late == Some(id) && leader != Some(id) {
            (row.accepted, row.committed) = (1_000, 1_000);
            (next, read) = (20, 20);
        }
        let cursor = GroupCursor {
            group: WORKERS,
            member: None,
            offset: Some(read),
        };
        let groups = Vec::from_iter((index == 0).then_some(workers));
        let log = log(next, groups, vec![cursor]);
        row.log = (self.busy != Some((id, index))).then_some(log);
        row
    }
}

/// The three brokers in `state`, which a test can change, and clients of those
/// in `watched`.
async fn brokers(state: State, watched: &[NodeId]) -> (Arc<Mutex<State>>, Brokers) {
    let context = ozzy::Context::current();
    let state = Arc::new(Mutex::new(state));
    let mut named = Vec::new();
    for (name, id) in [("broker-a", A), ("broker-b", B), ("broker-c", C)] {
        let endpoint = format!("inproc://ozzy-pretended-{name}");
        let shared = Arc::clone(&state);
        let says = move |request| Some(shared.lock().unwrap().answer(id, &request));
        pretend(&context, &endpoint, says).await;
        if watched.contains(&id) {
            named.push((name.to_owned(), endpoint.as_str().into()));
        }
    }
    let brokers = Brokers::connect(&context, named).await.unwrap();
    (state, brokers)
}

/// Only the first request goes to a broker of another protocol version.
#[tokio::test(start_paused = true)]
async fn a_broker_of_another_protocol_version_is_asked_nothing_else() {
    let context = ozzy::Context::current();
    let endpoint = "inproc://ozzy-pretended-later";
    let later = ozzy_proto::VERSION + 1;
    let says = move |request| {
        assert_eq!(request, Request::Version);
        Some(Reply::Version {
            protocol: later,
            release: "9.9.9".into(),
        })
    };
    pretend(&context, endpoint, says).await;
    let named = vec![("broker-a".to_owned(), endpoint.into())];
    let brokers = Brokers::connect(&context, named).await.unwrap();
    let refused = run(&brokers, Command::Partitions).await.unwrap_err();
    let expected = format!("broker-a: the broker speaks protocol version {later} and this program");
    assert!(refused.starts_with(&expected), "{refused}");
    brokers.close().await;
}

/// Change `state` a second from now.
fn soon(state: &Arc<Mutex<State>>, change: impl FnOnce(&mut State) + Send + 'static) {
    let state = Arc::clone(state);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        change(&mut state.lock().unwrap());
    });
}

/// What `command` prints, or why it fails. It takes no longer than a person
/// waits.
async fn run(brokers: &Brokers, command: Command) -> Result<String, String> {
    let since = Instant::now();
    let answer = command.run(brokers).await;
    assert!(since.elapsed() < Duration::from_secs(20), "{answer:?}");
    answer.map(|answer| answer.show(false))
}

const MAY_LEAD: &str =
    "broker-a may still lead orders/1: an election runs, or a shard does not answer";

fn drain(broker: &str) -> Command {
    Command::Drain {
        broker: broker.into(),
    }
}

#[tokio::test(start_paused = true)]
async fn drain_waits_until_every_leader_is_known() {
    let leaders = [Some(A), None, Some(B)];
    let state = State {
        leaders,
        ..State::default()
    };
    let (state, brokers) = brokers(state, &[A, B, C]).await;
    soon(&state, |state| state.leaders[1] = Some(A));
    let drained = run(&brokers, drain("broker-a")).await;
    assert_eq!(
        drained.unwrap(),
        "broker-a leads nothing; moved 2 partitions\n"
    );
    assert!(!state.lock().unwrap().leaders.contains(&Some(A)));
    brokers.close().await;
}

/// It moves what it can, and says what it cannot tell.
#[tokio::test(start_paused = true)]
async fn drain_names_partitions_whose_leader_nobody_knows() {
    let state = State {
        leaders: [Some(A), None, Some(B)],
        ..State::default()
    };
    let (state, brokers) = brokers(state, &[A, B, C]).await;
    let unknown = run(&brokers, drain("broker-a")).await.unwrap_err();
    assert_eq!(unknown, MAY_LEAD);
    let now = state.lock().unwrap().leaders;
    assert!(now[1].is_none() && !now.contains(&Some(A)), "{now:?}");
    brokers.close().await;
}

/// With one endpoint, only that broker can say what it leads. With all of them
/// the others know, but not how far they are.
#[tokio::test(start_paused = true)]
async fn drain_names_partitions_of_a_silent_shard() {
    for watched in [&[A][..], &[A, B, C]] {
        let state = State {
            leaders: [Some(B), Some(A), Some(B)],
            silent: vec![(A, 1)],
            ..State::default()
        };
        let (state, brokers) = brokers(state, watched).await;
        let unknown = run(&brokers, drain("broker-a")).await.unwrap_err();
        assert_eq!(unknown, MAY_LEAD);
        if watched.len() > 1 {
            soon(&state, |state| state.silent.clear());
            let drained = run(&brokers, drain("broker-a")).await;
            assert_eq!(
                drained.unwrap(),
                "broker-a leads nothing; moved 1 partition\n"
            );
        }
        brokers.close().await;
    }
}

/// A leader keeps a partition that the others still copy. The others move.
#[tokio::test(start_paused = true)]
async fn a_partition_that_is_not_handed_over_holds_up_no_other() {
    let state = || State {
        leaders: [Some(A); 3],
        kept: Some(1),
        ..State::default()
    };
    let kept = format!("orders/1: {KEPT}");
    let (now, asked) = brokers(state(), &[A, B, C]).await;
    let refused = run(&asked, drain("broker-a")).await.unwrap_err();
    assert_eq!(refused, kept);
    let leaders = now.lock().unwrap().leaders;
    assert_eq!(
        leaders.map(|leader| leader == Some(A)),
        [false, true, false]
    );
    asked.close().await;

    let mut state = state();
    state.kept = Some(2);
    let (now, asked) = brokers(state, &[A, B, C]).await;
    let refused = run(&asked, Command::Balance).await.unwrap_err();
    assert_eq!(refused, format!("orders/2: {KEPT}"));
    let leaders = now.lock().unwrap().leaders.into_iter();
    assert_eq!(leaders.filter(|leader| *leader == Some(A)).count(), 2);
    asked.close().await;
}

#[tokio::test(start_paused = true)]
async fn balance_says_who_leads_too_few_and_why() {
    let state = State {
        leaders: [Some(A); 3],
        late: Some(B),
        ..State::default()
    };
    let (state, brokers) = brokers(state, &[A, B, C]).await;
    let uneven = run(&brokers, Command::Balance).await.unwrap_err();
    let expected = "broker-b leads 0 partitions and broker-a 2. It cannot lead more now: ";
    assert!(uneven.starts_with(expected), "{uneven}");
    assert!(
        uneven.ends_with("1,000 operations behind or more"),
        "{uneven}"
    );
    state.lock().unwrap().late = None;
    let even = run(&brokers, Command::Balance).await.unwrap();
    assert_eq!(even, "the leaders are spread evenly; moved 1 partition\n");
    brokers.close().await;
}

#[tokio::test(start_paused = true)]
async fn groups_wait_until_every_partition_shows_its_records() {
    for silent in [false, true] {
        let state = State {
            leaders: [Some(A); 3],
            silent: silent.then_some((A, 1)).into_iter().collect(),
            busy: (!silent).then_some((A, 1)),
            ..State::default()
        };
        let (state, brokers) = brokers(state, &[A]).await;
        let missing = run(&brokers, Command::Groups).await.unwrap_err();
        let expected = "no answer about the records of orders/1, so the lag is not known: ";
        assert!(missing.starts_with(expected), "{missing}");
        soon(&state, |state| {
            state.silent.clear();
            state.busy = None;
        });
        let groups = run(&brokers, Command::Groups).await.unwrap();
        assert!(
            groups.contains("orders/workers  0        3           30"),
            "{groups}"
        );
        brokers.close().await;
    }
}

/// A copy that catches up shows less lag than there is.
#[tokio::test(start_paused = true)]
async fn groups_do_not_take_the_lag_of_a_copy_that_is_behind() {
    let expected = "no answer about the records of orders/";
    for watched in [&[B][..], &[A, B]] {
        let state = State {
            leaders: [Some(A); 3],
            late: Some(B),
            busy: Some((A, 1)),
            ..State::default()
        };
        let (state, brokers) = brokers(state, watched).await;
        let missing = run(&brokers, Command::Groups).await.unwrap_err();
        assert!(missing.starts_with(expected), "{missing}");
        soon(&state, |state| (state.late, state.busy) = (None, None));
        let groups = run(&brokers, Command::Groups).await.unwrap();
        assert!(
            groups.contains("orders/workers  0        3           30"),
            "{groups}"
        );
        brokers.close().await;
    }
}

/// A broker that hangs still has its connection. A command goes to another
/// one, and says so if there is none.
#[tokio::test(start_paused = true)]
async fn a_command_leaves_a_broker_that_hangs_alone() {
    let context = ozzy::Context::current();
    let hangs = "inproc://ozzy-pretended-hanging";
    let works = "inproc://ozzy-pretended-working";
    pretend(&context, hangs, |_| None).await;
    pretend(&context, works, |request| match request {
        Request::Version => Some(Reply::Version {
            protocol: ozzy_proto::VERSION,
            release: "1.2.3".into(),
        }),
        Request::Topics => Some(Reply::refused(RefusalKind::NotAllowed, "not allowed")),
        Request::DeleteGroup { .. } => Some(Reply::GroupDeleted(Some(WORKERS))),
        other => panic!("{other:?}"),
    })
    .await;
    let delete = || Command::DeleteGroup {
        topic: "orders".into(),
        name: "workers".into(),
    };
    let named = |endpoint: &str| (endpoint.to_owned(), endpoint.into());

    let both = vec![named(hangs), named(works)];
    let brokers = Brokers::connect(&context, both).await.unwrap();
    let since = Instant::now();
    let deleted = run(&brokers, delete()).await.unwrap();
    assert!(deleted.starts_with("deleted group orders/workers"));
    assert!(since.elapsed() < Duration::from_secs(1));
    brokers.close().await;

    let brokers = Brokers::connect(&context, vec![named(hangs)])
        .await
        .unwrap();
    let refused = run(&brokers, delete()).await.unwrap_err();
    assert_eq!(refused, format!("no reply from {hangs} in 5 s"));
    brokers.close().await;
}
