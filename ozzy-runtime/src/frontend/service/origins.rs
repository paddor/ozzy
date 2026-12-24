//! The stores behind each broker peer.
//!
//! A broker names the origin of its stores in every HELLO and WELCOME. The
//! origin stays while the broker serves those stores and changes when they
//! were made anew. A peer that comes back with another origin lost what it
//! had stored and acknowledged, so it gets no link: without one it neither
//! votes nor counts toward a quorum. The first origin a peer names is kept
//! before its link exists, so a later run of this broker refuses a changed
//! one too.
//!
//! A broker that replaces a lost one says so beside its new origin. It
//! holds every replicated log as a nonvoting copy until the copy has the
//! log of the other two, so it gets its link, and its new origin is kept
//! in place of the lost one. One that lost some of its stores holds voting
//! copies in the others, so it names the origins it had with them. It gets
//! its link only from a peer that knows one of these.

use super::{Kind, NodeId, ReceiveError, Service};
use ozzy_proto::handshake::StoreReplacement;
use std::collections::BTreeMap;

/// Keeps a peer's origin for later runs. `false` when it could not.
type Keep = Box<dyn FnMut(NodeId, u128) -> bool + Send>;

pub(super) struct Origins {
    /// The name of each broker peer, for the log.
    names: BTreeMap<NodeId, String>,
    known: BTreeMap<NodeId, u128>,
    keep: Keep,
    /// What each refused peer last named, so one refusal is logged once.
    refused: BTreeMap<NodeId, Option<u128>>,
}

impl std::fmt::Debug for Origins {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Origins")
            .field("known", &self.known)
            .field("refused", &self.refused)
            .finish_non_exhaustive()
    }
}

impl Service {
    /// Name `local` as the origin of this broker's stores, and link only
    /// broker peers that name the origin `known` holds for them. `keep`
    /// stores the origin of a peer without one; it must be durable before
    /// it returns `true`, and it may block: it runs once per peer in the
    /// life of this broker's stores. The log calls a refused peer what
    /// `names` does. Install before negotiation; a service without it names
    /// no origin and checks none.
    pub fn install_origins(
        &mut self,
        local: u128,
        names: impl IntoIterator<Item = (NodeId, String)>,
        known: impl IntoIterator<Item = (NodeId, u128)>,
        keep: impl FnMut(NodeId, u128) -> bool + Send + 'static,
    ) {
        self.sessions.set_origin(local);
        self.origins = Some(Origins {
            names: names.into_iter().collect(),
            known: known.into_iter().collect(),
            keep: Box::new(keep),
            refused: BTreeMap::new(),
        });
    }

    /// Say in every HELLO and WELCOME that the local origin is new because
    /// of what this broker `lost`. It holds every replicated log it lost as
    /// a nonvoting copy until it has the log of the other two.
    pub const fn announce_replacement(&mut self, lost: StoreReplacement) {
        self.sessions.set_replacement(lost);
    }

    /// Refuse the handshake of a broker whose stores are not the ones it
    /// had, or cannot be told to be.
    pub(super) fn check_origin(
        &mut self,
        peer: NodeId,
        kind: Kind,
        (named, lost): (Option<u128>, Option<StoreReplacement>),
    ) -> Result<(), ReceiveError> {
        let Some(origins) = self.origins.as_mut().filter(|_| kind == Kind::Broker) else {
            return Ok(());
        };
        let known = origins.known.get(&peer).copied();
        let replaces = |known| lost.is_some_and(|lost| lost.replaces(known));
        let admitted = match (known, named) {
            (Some(known), Some(named)) if known == named => true,
            (Some(known), Some(_)) if !replaces(known) => false,
            (_, Some(named)) => {
                let kept = (origins.keep)(peer, named);
                if kept {
                    origins.known.insert(peer, named);
                }
                kept
            }
            (_, None) => false,
        };
        if admitted {
            origins.refused.remove(&peer);
            return Ok(());
        }
        if origins.refused.insert(peer, named) != Some(named) {
            let reason = match (known, named) {
                (_, None) => "names no store origin",
                (Some(_), _) if lost.is_none() => {
                    "serves other stores than before; start it as a replacement"
                }
                (Some(known), _) if !replaces(known) => {
                    "lost some stores and kept others, which are not the ones known here; \
                     empty all its devices and replace them in one command"
                }
                _ => "has a store origin that could not be kept",
            };
            let name = origins.names.get(&peer).map_or("a broker", String::as_str);
            crate::profiling::log(
                crate::profiling::Level::Warn,
                &format!("refused the link to {name}: it {reason}"),
            );
        }
        Err(ReceiveError::Origin)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{remote, setup};
    use super::*;
    use bytes::Bytes;
    use omq_tokio::Message;
    use ozzy_proto::handshake::{self, FormerOrigins};
    use std::sync::{Arc, Mutex};

    const BROKER: [u8; 16] = [8; 16];

    /// One HELLO of a fresh run of `id`, naming `origin`.
    fn hello(service: &Service, id: u8, roles: u32, origin: Option<u128>) -> Message {
        let mut sessions = remote(id, roles);
        if let Some(origin) = origin {
            sessions.set_origin(origin);
        }
        Message::with_prefix(
            Bytes::copy_from_slice(&[id; 16]),
            Message::multipart(sessions.start(service.dispatcher.local).unwrap()),
        )
    }

    fn broker(service: &Service, origin: Option<u128>) -> Message {
        hello(service, 8, handshake::OWNER | 8, origin)
    }

    /// One HELLO of a broker on the stores `origin` after what it `lost`.
    fn replacing(service: &Service, origin: u128, lost: StoreReplacement) -> Message {
        let mut sessions = remote(8, handshake::OWNER | 8);
        sessions.set_origin(origin);
        sessions.set_replacement(lost);
        Message::with_prefix(
            Bytes::copy_from_slice(&BROKER),
            Message::multipart(sessions.start(service.dispatcher.local).unwrap()),
        )
    }

    #[test]
    fn a_broker_links_only_under_the_origin_first_kept_for_it() {
        let (mut service, _lanes, _) = setup();
        let kept = Arc::new(Mutex::new(Vec::new()));
        let sink = kept.clone();
        service.install_origins(5, [], [], move |peer, origin| {
            sink.lock().unwrap().push((peer, origin));
            true
        });
        let peer = NodeId::from_bytes(BROKER);
        let message = broker(&service, Some(70));
        service.receive(message, 4096).unwrap();
        assert_eq!(*kept.lock().unwrap(), [(peer, 70)]);

        // The same stores again.
        let message = broker(&service, Some(70));
        service.receive(message, 4096).unwrap();
        let second = service.links().get(peer).unwrap().binding;
        assert_eq!(kept.lock().unwrap().len(), 1, "kept once");

        // A run on other stores, and one that names none.
        for origin in [Some(71), None] {
            let message = broker(&service, origin);
            assert!(matches!(
                service.receive(message, 4096),
                Err(ReceiveError::Origin)
            ));
            assert_eq!(service.links().get(peer).unwrap().binding, second);
        }
        assert_eq!(kept.lock().unwrap().len(), 1);

        // A client names no origin and needs none.
        let message = hello(&service, 1, handshake::PRODUCER, None);
        service.receive(message, 4096).unwrap();
        assert!(service.links().get(NodeId::from_bytes([1; 16])).is_some());
    }

    #[test]
    fn a_known_origin_holds_and_one_that_was_not_kept_grants_nothing() {
        let (mut service, _lanes, _) = setup();
        let peer = NodeId::from_bytes(BROKER);
        let durable = Arc::new(Mutex::new(false));
        let disk = durable.clone();
        service.install_origins(5, [], [], move |_, _| *disk.lock().unwrap());
        let message = broker(&service, Some(70));
        assert!(matches!(
            service.receive(message, 4096),
            Err(ReceiveError::Origin)
        ));
        assert!(service.links().get(peer).is_none());
        *durable.lock().unwrap() = true;
        let message = broker(&service, Some(71));
        service.receive(message, 4096).unwrap();
        assert!(service.links().get(peer).is_some(), "71 came first to disk");

        let (mut service, _lanes, _) = setup();
        service.install_origins(5, [], [(peer, 70)], |_, _| unreachable!());
        let message = broker(&service, Some(71));
        assert!(matches!(
            service.receive(message, 4096),
            Err(ReceiveError::Origin)
        ));
        let message = broker(&service, Some(70));
        service.receive(message, 4096).unwrap();
        assert!(service.links().get(peer).is_some());
    }

    #[test]
    fn a_replacement_links_under_its_new_origin_which_is_kept() {
        let (mut service, _lanes, _) = setup();
        let peer = NodeId::from_bytes(BROKER);
        let kept = Arc::new(Mutex::new(Vec::new()));
        let sink = kept.clone();
        service.install_origins(5, [], [(peer, 70)], move |peer, origin| {
            sink.lock().unwrap().push((peer, origin));
            true
        });
        let message = replacing(&service, 71, StoreReplacement::Whole);
        service.receive(message, 4096).unwrap();
        assert!(service.links().get(peer).is_some());
        assert_eq!(*kept.lock().unwrap(), [(peer, 71)]);

        // Later runs on the new stores need not say it again, and the lost
        // stores do not come back.
        let message = broker(&service, Some(71));
        service.receive(message, 4096).unwrap();
        let message = broker(&service, Some(70));
        assert!(matches!(
            service.receive(message, 4096),
            Err(ReceiveError::Origin)
        ));
        assert_eq!(kept.lock().unwrap().len(), 1);
    }

    /// It kept voting copies, so what it kept has to be what its peer knows.
    #[test]
    fn a_replacement_of_some_stores_links_only_to_a_peer_that_knows_the_others() {
        let peer = NodeId::from_bytes(BROKER);
        let lost = |origins: &[u128]| {
            StoreReplacement::Partial(FormerOrigins::new(origins.iter().copied()).unwrap())
        };
        for (known, origins, linked) in [
            (Some(70), &[70][..], true),
            // It lost some more before the first replacement ended.
            (Some(70), &[70, 72], true),
            (Some(72), &[70, 72], true),
            // It served under the new origin before.
            (Some(71), &[70], true),
            // It was provisioned like a new one in between.
            (Some(69), &[70, 72], false),
            (None, &[70], true),
        ] {
            let (mut service, _lanes, _) = setup();
            let kept = Arc::new(Mutex::new(Vec::new()));
            let sink = kept.clone();
            let recorded = known.map(|origin| (peer, origin));
            service.install_origins(5, [], recorded, move |_, origin| {
                sink.lock().unwrap().push(origin);
                true
            });
            let message = replacing(&service, 71, lost(origins));
            let received = service.receive(message, 4096);
            assert_eq!(received.is_ok(), linked, "{known:?} {origins:?}");
            assert_eq!(service.links().get(peer).is_some(), linked);
            let new = linked && known != Some(71);
            assert_eq!(*kept.lock().unwrap(), if new { vec![71] } else { vec![] });
            if !linked {
                assert!(matches!(received, Err(ReceiveError::Origin)));
                // With every store lost, it no longer matters.
                let message = replacing(&service, 72, StoreReplacement::Whole);
                service.receive(message, 4096).unwrap();
                assert_eq!(*kept.lock().unwrap(), [72]);
            }
        }
    }
}
