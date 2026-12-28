//! A leader stops cleanly and resumes its view under a new writer incarnation
//! while a follower still installs that view from its log.

use super::super::super::recovery::recovery_of;
use super::*;
use crate::replica_journal::OwnedRecoveryOpen;
use ozzy_replication::driver::CleanStop;

#[test]
fn a_follower_finishes_the_installation_that_its_leaders_restart_interrupted() {
    let context = "restart during an installation";
    let mut cluster = Cluster::new();
    // Broker 2 misses the first records, and then the leader is cut off.
    cluster.cut(2);
    for body in 1..=4 {
        cluster.propose(0, body, context);
    }
    cluster.wait_caught_up(1, context);
    cluster.cut(0);
    cluster.join(1, 2, LinkSessionId::from_bytes([80; 16]));

    // It votes for view 1 and starts to install it, but gets no history yet.
    cluster.transport.starved = Some(2);
    cluster.now += Duration::from_secs(3);
    let installs = cluster.run_until(|nodes| nodes[1].status().normal.is_some());
    assert!(installs, "{:#?}", cluster.statuses());
    for peer in [1, 2] {
        cluster.join(0, peer, LinkSessionId::from_bytes([81; 16]));
    }
    assert!(cluster.run_until(|nodes| leader(nodes) == Some(1)));
    assert_eq!(cluster.status(2).normal, None);
    assert_ne!(cluster.transport.unanswered, 0);
    cluster.restart(1, LinkSessionId::from_bytes([82; 16]));
    cluster.transport.starved = None;
    cluster.propose(1, 5, context);
    for actor in [0, 2] {
        cluster.wait_caught_up(actor, context);
    }
    let views: Vec<_> = (cluster.statuses().iter())
        .map(|status| status.scope.view)
        .collect();
    assert_eq!(views, [1; 3], "nobody had to leave the view");
    cluster.close();
}

impl Cluster {
    /// Establish `session` between two actors.
    pub(super) fn join(&mut self, one: usize, other: usize, session: LinkSessionId) {
        self.connect(one, other, session);
        self.connect(other, one, session);
    }

    /// Stop `actor`, a leader, cleanly and start it again at once. Its peers
    /// link to it in `session`.
    fn restart(&mut self, actor: usize, session: LinkSessionId) {
        self.reopen(actor, session, |stop| {
            Some(stop.expect("a leader whose log is durable stops cleanly"))
        });
    }

    /// Start `actor` again from its store, with what `evidence` keeps of a
    /// leader's clean stop. Its peers link to it in `session`.
    pub(super) fn reopen(
        &mut self,
        actor: usize,
        session: LinkSessionId,
        evidence: impl FnOnce(Option<CleanStop>) -> Option<CleanStop>,
    ) {
        let old = self.running(actor);
        let stop = drive(&mut self.controller, old.stop()).unwrap();
        self.start_again(actor, session, evidence(stop));
    }

    /// End `actor` in the middle of what it does, and start it again from
    /// what its store has once the device is idle.
    pub(super) fn crash(&mut self, actor: usize, session: LinkSessionId) {
        drop(self.running(actor));
        while !self.controller.jobs().is_empty() {
            settle(&mut self.controller, &[]);
        }
        self.start_again(actor, session, None);
    }

    /// Stop `actor` and start it again without a vote, as `ozzy recover
    /// --quarantine` does. It keeps its sessions.
    pub(super) fn quarantine(&mut self, actor: usize) {
        let old = self.running(actor);
        drive(&mut self.controller, old.shutdown()).unwrap();
        let settings = ActorSettings {
            segments: self.segments,
            ..Self::settings()
        };
        let store = actor_journal(0, actor as u8, settings);
        let recovery = recovery_of(
            &mut self.controller,
            self.io.clone(),
            (store, OwnedRecoveryOpen::Quarantine),
            self.sessions[actor],
            payload_memory(actor as u8).as_ref(),
        );
        let recovery = Node::Recovering(Box::new(ScheduledRecovery::new(recovery)));
        self.nodes.insert(actor, recovery);
    }

    pub(super) fn running(&mut self, actor: usize) -> Scheduled {
        match self.nodes.remove(actor) {
            Node::Normal(actor) => actor,
            Node::Recovering(_) => panic!("actor {actor} is recovering"),
        }
    }

    pub(super) fn start_again(
        &mut self,
        actor: usize,
        session: LinkSessionId,
        stop: Option<CleanStop>,
    ) {
        let settings = ActorSettings {
            sessions: [session; 3],
            restarts: self.restarts,
            segments: self.segments,
            ..Self::settings()
        };
        self.restarts += 1;
        let mut new = restarted_actor(&mut self.controller, &self.io, actor as u8, stop, settings);
        self.lanes[actor] = new.take_submitter().unwrap();
        self.buffers[actor] = Some(new.lease_proposal_buffer().unwrap());
        let mut new = Scheduled::new(new).unwrap();
        new.enable_publication();
        self.nodes.insert(actor, Node::Normal(new));
        self.sessions[actor] = [session; 3];
        self.transport.lanes[actor].clear();
        for peer in (0..3).filter(|peer| *peer != actor) {
            self.connect(peer, actor, session);
        }
    }
}
