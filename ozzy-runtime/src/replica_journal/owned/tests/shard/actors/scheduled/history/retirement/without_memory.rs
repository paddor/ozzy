//! The returning copy installs the later log, and reads what it shares with
//! that from its own. Its shard has no memory for the read.

use super::super::super::healthy_pair::donor_memory::{fill, shard_memory};
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    MemoryReturns,
    AnotherLeads,
    Stops,
}

#[test]
fn a_copy_that_cannot_read_its_own_log_votes_and_stops() {
    for then in [Then::MemoryReturns, Then::AnotherLeads, Then::Stops] {
        let mut group = Retired::new(REMOTE_SOURCE, Tail { shared: 3, own: 1 });
        let memory = shard_memory();
        MEMORY.set(Some((RETURNED as u8, memory.clone())));
        let mut actors: Vec<_> = (0..3).map(|index| group.open(index)).collect();
        MEMORY.set(None);
        let accepted = group.accepted;
        let done = |actor: &Scheduled| serves(actor, REMOTE_SOURCE, accepted);

        // The first copy retired what the returning one has to prove.
        let mut held = fill(&memory);
        let last = actors.pop().unwrap();
        assert!(!group.run_until(QUIET, &mut actors, |actors| done(&actors[RETURNED])));
        let view = actors[RETURNED].status().scope.view;
        if then == Then::Stops {
            let returned = actors.pop().unwrap();
            drive(&mut group.controller, returned.stop()).unwrap();
        } else {
            actors.push(last);
            if then == Then::AnotherLeads {
                group.cut = Some(0);
                let votes = group.run_until(PATIENCE, &mut actors, |actors| {
                    let status = actors[RETURNED].status();
                    status.scope.view > view && !status.disk_pending
                });
                assert!(votes, "{:#?}", statuses(&actors));
                group.cut = None;
            }
            held.clear();
            let installed =
                group.run_until(PATIENCE, &mut actors, |actors| actors.iter().all(done));
            assert!(installed, "{then:?}: {:#?}", statuses(&actors));
        }
        group.close(actors);
    }
}
