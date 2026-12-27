//! A voter repeats what its primary has yet to pin or read.

use super::*;

/// What a primary sends the voter that repeats itself, in order.
#[derive(Debug, PartialEq, Eq)]
enum Heard {
    /// The primary works on this request.
    Pending(RequestId),
    Offer,
    Chunk,
    Operations,
}

impl Asker {
    /// All that the primary sends this copy within a while.
    fn hears(self, cluster: &mut Cluster) -> Vec<Heard> {
        let next = |message: ReplicaMessage<'_>| match message {
            ReplicaMessage::HistoryPending(notice) => Some(Heard::Pending(notice.request_id)),
            ReplicaMessage::Recovery(RecoveryMessage::State(_)) => Some(Heard::Offer),
            ReplicaMessage::Checkpoint(CheckpointMessage::Chunk { .. }) => Some(Heard::Chunk),
            ReplicaMessage::Ops(_) => Some(Heard::Operations),
            _ => None,
        };
        std::iter::from_fn(|| self.hear(cluster, next)).collect()
    }

    /// Say `request` and again after `turns`.
    fn say_twice(self, cluster: &mut Cluster, request: &Request, turns: u32) {
        for turns in [turns, 0] {
            self.say(cluster, |sender, session, metadata| {
                let limits = WireLimits::default();
                match *request {
                    Request::Chunk(request) => {
                        let message = CheckpointMessage::Request(request);
                        wire::encode_checkpoint(sender, session, message, metadata, limits)
                    }
                    Request::Fetch(request) => {
                        wire::encode_fetch(sender, session, request, metadata, limits)
                    }
                }
                .unwrap()
            });
            cluster.steps(turns);
        }
    }
}

enum Request {
    Chunk(CheckpointRequest),
    Fetch(FetchOps),
}

/// The primary reads once for a request and its repeats, and says that it has
/// yet to. It never says so about a request it has read for: that answer was
/// lost, or there was none, and the voter must not wait for it for ever.
#[test]
fn a_primary_says_that_it_works_on_a_request_until_it_has_read_for_it() {
    let mut cluster = lagging_voter();
    let asker = voter(1, 0);
    let scope = cluster.status(0).scope;
    asker.request(&mut cluster, scope);
    let pinned = RequestId::from_bytes([200; 16]);
    let heard = asker.hears(&mut cluster);
    assert_eq!(heard, [Heard::Pending(pinned), Heard::Offer]);

    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    // The second one comes before the read begins, or while it runs.
    for turns in [0, 1] {
        let mut chunk = asker.chunk_request(&offer, 0);
        chunk.request_id = RequestId::from_bytes([230 + turns as u8; 16]);
        let mut fetch = asker.fetch_request(&offer);
        fetch.request_id = RequestId::from_bytes([240 + turns as u8; 16]);
        for (id, request, answer) in [
            (chunk.request_id, Request::Chunk(chunk), Heard::Chunk),
            (fetch.request_id, Request::Fetch(fetch), Heard::Operations),
        ] {
            asker.say_twice(&mut cluster, &request, turns);
            let heard = asker.hears(&mut cluster);
            assert_eq!(heard.len(), 2, "{heard:?}");
            assert!(heard.contains(&Heard::Pending(id)) && heard.contains(&answer));
            asker.say_twice(&mut cluster, &request, turns);
            let heard = asker.hears(&mut cluster);
            assert!(!heard.is_empty() && !heard.contains(&Heard::Pending(id)));
        }
    }
    cluster.finish();
}

/// Nor does a copy hear it that does not vote. It has no view to keep.
#[test]
fn a_primary_says_nothing_of_its_work_to_a_copy_without_a_vote() {
    let mut cluster = lagging_voter();
    let asker = voter(1, 0).nonvoting();
    let scope = cluster.status(0).scope;
    asker.request(&mut cluster, scope);
    assert_eq!(asker.hears(&mut cluster), [Heard::Offer]);
    cluster.finish();
}
