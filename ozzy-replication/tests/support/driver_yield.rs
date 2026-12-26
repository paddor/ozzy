//! An elected primary that cannot install the log it selected, because its
//! voter retired what follows this copy's own.

use super::checkpoint::{NOW, end, frozen, promised, scope};
use super::*;
use ozzy_replication::{DoViewChange, HistoryEvidence, InstallTicket, LogSource, OpNumber};

/// What the other voters retired, and no other log holds.
const RETIRED: OpNumber = OpNumber(3);

/// The vote of node `from` for view 1, with its report.
fn vote(elected: &mut ReplicaDriver, from: u8, log: FrozenLog) {
    let first = StartViewChange { scope: scope(1) };
    let report = DoViewChange {
        scope: scope(1),
        generation: JournalGeneration(7),
        log,
    };
    for message in [
        Control::StartViewChange(first),
        Control::DoViewChange(report),
    ] {
        elected.receive(node(from), message, NOW).unwrap();
    }
}

fn lookup(source: LogSource, expected: Prefix) -> HistoryEvidence {
    if source.voter != node(1) && expected.op <= RETIRED {
        HistoryEvidence::Retired
    } else {
        HistoryEvidence::Digest(expected.digest)
    }
}

/// Node 1 as the primary of view 1, which starts to install the log it
/// selected. Its own ends after operation 2, the one of node `source` is `log`.
fn elected(source: u8, log: FrozenLog) -> (ReplicaDriver, InstallTicket) {
    let mut elected = promised(1, 2, 1);
    vote(&mut elected, source, log);
    start(&mut elected, NOW);
    assert_eq!(elected.poll(NOW).unwrap(), None); // Its own report.
    elected
        .select(|source, expected| Some(lookup(source, expected)))
        .unwrap();
    let ticket = elected
        .begin_install(None, JournalGeneration(201), |_, _| None)
        .unwrap();
    (elected, ticket)
}

/// The election of the later view needs one more promise, not a timeout, and
/// this copy takes part in it with the log it always had.
#[test]
fn a_primary_that_cannot_install_the_selected_log_yields_to_its_voter() {
    for (source, view) in [(2, 2), (0, 3)] {
        let (mut elected, ticket) = elected(source, frozen(6, 4));
        assert_eq!(ticket.source().voter, node(source));
        assert_eq!(elected.step_down(node(source), NOW).unwrap(), Some(view));
        assert_eq!(elected.scope(), scope(view));
        // What it staged goes first.
        assert_eq!(elected.poll(NOW).unwrap(), None);
        elected.complete_abandon(ticket, NOW).unwrap();
        persist(&mut elected, NOW);
        let first = start(&mut elected, NOW);
        assert_eq!(
            first,
            Control::StartViewChange(StartViewChange { scope: scope(view) })
        );
        elected.receive(node(source), first, NOW).unwrap();
        let Some(Action::Send { to, message }) = elected.poll(NOW).unwrap() else {
            panic!("a report to the next primary");
        };
        let Control::DoViewChange(report) = message else {
            panic!("a report to the next primary");
        };
        assert_eq!((to, report.log), (node(source), frozen(2, 1)));
    }
}

/// A copy whose log ranks highest is its own source. It alone may hold what a
/// quorum confirmed, so it never hands its view to another.
#[test]
fn only_the_primary_that_installs_the_log_of_another_voter_yields() {
    let refuses_for = |driver: &mut ReplicaDriver, target| {
        let before = driver.scope();
        assert!(matches!(
            driver.step_down(node(target), NOW),
            Err(DriverError::Replication(ReplicationError::WrongRole))
        ));
        assert_eq!(driver.scope(), before);
    };
    let refuses = |driver: &mut ReplicaDriver| {
        for target in 0..3 {
            refuses_for(driver, target);
        }
    };
    let mut choosing = promised(1, 2, 1);
    refuses(&mut choosing);
    vote(&mut choosing, 0, frozen(6, 4));
    refuses(&mut choosing);

    let (mut highest, ticket) = elected(0, frozen(1, 1));
    assert_eq!(ticket.source().voter, node(1));
    assert_eq!(ticket.accepted(), end(2));
    refuses(&mut highest);

    let mut backup = checkpoint::starting(&checkpoint::installed(6, 4), 2, 1);
    refuses(&mut backup);

    // Once is enough: the view it asked for has another primary.
    let (mut elected, _) = elected(0, frozen(6, 4));
    refuses_for(&mut elected, 1);
    refuses_for(&mut elected, 2);
    elected.step_down(node(0), NOW).unwrap();
    refuses(&mut elected);
}

/// The view it yields to ends like any other. The voter that should lead it
/// may be gone, so nothing but time and a second voter moves this copy on.
#[test]
fn a_yield_that_nobody_answers_goes_again_and_leaves_no_view_early() {
    let (mut elected, ticket) = elected(2, frozen(6, 4));
    let view = elected.step_down(node(2), NOW).unwrap().unwrap();
    elected.complete_abandon(ticket, NOW).unwrap();
    persist(&mut elected, NOW);
    let first = Action::Broadcast(start(&mut elected, NOW));
    let mut sent = 0;
    for millis in 1..2000 {
        let now = Duration::from_millis(millis);
        while let Some(action) = elected.poll(now).unwrap() {
            if action == first {
                sent += 1;
                continue;
            }
            assert_eq!(action, Action::Broadcast(Control::ExitView(scope(view))));
            assert!(now >= timing().election_timeout);
        }
        assert_eq!(elected.scope(), scope(view));
        assert!(sent > 0 || now <= timing().retransmit);
    }
}
