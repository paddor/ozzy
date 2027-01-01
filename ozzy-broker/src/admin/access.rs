//! Who asks the admin endpoint for something, and whether they may.

use omq_tokio::Identity;
use ozzy_proto::{
    access::{Subject, TopicRight},
    admin::Request,
};
use ozzy_runtime::{frontend::SharedPolicy, transport::decode_peer_identity};
use std::{fmt, sync::Arc};

/// One request on its way to an answer.
#[derive(Clone, Debug)]
pub(super) struct Asker {
    /// Where the reply goes.
    pub(super) peer: Identity,
    /// The request's ID, which the reply repeats.
    pub(super) id: u64,
    /// Who sent it, for the log line of what it changed.
    pub(super) caller: Caller,
}

/// Whom a peer of the admin endpoint acts for.
#[derive(Clone, Debug)]
pub(super) enum Caller {
    /// The network is trusted: everybody who connects is an admin.
    Trusted,
    /// The holder of the key the peer's node ID names.
    Known(Arc<Subject>),
    Unknown,
}

impl Caller {
    /// The peer called `identity` as `policy` knows it. Without a policy the
    /// network is trusted.
    pub(super) fn new(policy: Option<&SharedPolicy>, identity: &[u8]) -> Self {
        let Some(policy) = policy else {
            return Self::Trusted;
        };
        let node = decode_peer_identity(identity);
        let subject = node.and_then(|node| policy.current().subject(node).cloned());
        subject.map_or(Self::Unknown, Self::Known)
    }

    /// Whether it may make `request`. `topic` finds the topic that the
    /// request names by an ID; one this broker does not know is for admins
    /// to ask about.
    pub(super) fn may(&self, request: &Request, topic: impl FnOnce() -> Option<String>) -> bool {
        // A client asks this first, whatever it may do afterwards.
        if *request == Request::Version {
            return true;
        }
        let subject = match self {
            Self::Trusted => return true,
            Self::Unknown => return false,
            Self::Known(subject) => subject,
        };
        let manages = |topic: &str| subject.allows(TopicRight::Manage, topic);
        match request {
            Request::Version => true,
            Request::Broker
            | Request::Counters
            | Request::Partitions
            | Request::Connections
            | Request::Clients
            | Request::Devices
            | Request::Logs
            | Request::Topics => subject.observes(),
            Request::DeleteGroup { topic, .. } | Request::ResetGroup { topic, .. } => {
                manages(topic)
            }
            Request::CreateTopic(topic) => manages(&topic.name),
            Request::DeleteTopic(_)
            | Request::SetRetention { .. }
            | Request::AddPartitions { .. } => {
                topic().map_or_else(|| subject.administers(), |name| manages(&name))
            }
            // Admins drain a broker of the brokers' own topics too.
            Request::MoveLeader { .. } => {
                subject.administers() || topic().is_some_and(|name| manages(&name))
            }
            Request::Principals => subject.lists_principals(),
            Request::SetPrincipal { .. }
            | Request::RemovePrincipal { .. }
            | Request::ResetPrincipals => subject.administers(),
        }
    }
}

impl fmt::Display for Caller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Trusted => f.write_str("admin"),
            Self::Known(subject) => subject.fmt(f),
            Self::Unknown => f.write_str("unknown peer"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_proto::{
        GroupId, NodeId, TopicId,
        access::{Policy, Principal, PublicKey},
        admin::{NewTopic, TopicPolicy},
        group::Start,
    };

    fn key(byte: u8) -> PublicKey {
        PublicKey::from_bytes([byte; 32]).unwrap()
    }

    /// Broker 1, admin 2, principal 3 with `principal`'s rights.
    fn caller(byte: u8, principal: Principal) -> Caller {
        let configured = Policy::configured([
            (Subject::Broker("one".into()), vec![key(1)]),
            (Subject::Admin("ops".into()), vec![key(2)]),
        ]);
        let principal = Principal {
            name: "tool".into(),
            keys: vec![key(3)],
            ..principal
        };
        let policy = SharedPolicy::new(configured.unwrap().with_principals([&principal]));
        let node = key(byte).fresh_node_id();
        Caller::new(Some(&policy), &ozzy_runtime::transport::peer_identity(node))
    }

    fn queries() -> [Request; 8] {
        [
            Request::Broker,
            Request::Counters,
            Request::Partitions,
            Request::Connections,
            Request::Clients,
            Request::Devices,
            Request::Logs,
            Request::Topics,
        ]
    }

    /// The changes of `topic`.
    fn changes(topic: &str) -> [Request; 5] {
        [
            Request::ResetGroup {
                topic: topic.into(),
                name: "readers".into(),
                partition: None,
                to: Start::Latest,
            },
            Request::DeleteGroup {
                topic: topic.into(),
                name: "readers".into(),
            },
            Request::CreateTopic(NewTopic {
                name: topic.into(),
                partitions: 1,
                policy: TopicPolicy::default(),
            }),
            Request::DeleteTopic(TopicId::from_bytes([1; 16])),
            Request::SetRetention {
                topic: TopicId::from_bytes([1; 16]),
                age_secs: Some(60),
                bytes: None,
            },
        ]
    }

    fn administration() -> [Request; 4] {
        [
            Request::Principals,
            Request::SetPrincipal {
                principal: Principal::default(),
                replaces: None,
            },
            Request::RemovePrincipal {
                name: "tool".into(),
                replaces: 1,
            },
            Request::ResetPrincipals,
        ]
    }

    fn moving() -> Request {
        Request::MoveLeader {
            group: GroupId::from_bytes([1; 16]),
            to: NodeId::from_bytes([2; 16]),
        }
    }

    /// Which of `requests` `caller` may make, while every ID is of `topic`.
    fn allowed<const N: usize>(caller: &Caller, requests: [Request; N], topic: &str) -> [bool; N] {
        requests.map(|request| caller.may(&request, || Some(topic.to_owned())))
    }

    #[test]
    fn each_request_needs_its_right() {
        let none = caller(3, Principal::default());
        assert_eq!(allowed(&none, queries(), "orders"), [false; 8]);
        assert_eq!(allowed(&none, changes("orders"), "orders"), [false; 5]);
        assert_eq!(allowed(&none, administration(), "orders"), [false; 4]);

        let observer = Principal {
            observe: true,
            ..Principal::default()
        };
        let observer = caller(3, observer);
        assert_eq!(allowed(&observer, queries(), "orders"), [true; 8]);
        assert_eq!(allowed(&observer, changes("orders"), "orders"), [false; 5]);

        let manager = Principal {
            manage: vec!["orders.*".parse().unwrap()],
            read: vec!["*".parse().unwrap()],
            write: vec!["*".parse().unwrap()],
            ..Principal::default()
        };
        let manager = caller(3, manager);
        assert_eq!(allowed(&manager, queries(), "orders.a"), [false; 8]);
        let own = allowed(&manager, changes("orders.a"), "orders.a");
        assert_eq!(own, [true; 5]);
        let other = allowed(&manager, changes("invoices"), "invoices");
        assert_eq!(other, [false; 5]);
        assert_eq!(allowed(&manager, administration(), "orders.a"), [false; 4]);
        let gateway = Principal {
            gateway: true,
            ..Principal::default()
        };
        // It signs principals in, and changes none.
        let gateway = caller(3, gateway);
        let administered = allowed(&gateway, administration(), "orders");
        assert_eq!(administered, [true, false, false, false]);
        // It learns nothing about a topic ID it made up.
        let unknown = Request::DeleteTopic(TopicId::from_bytes([2; 16]));
        assert!(!manager.may(&unknown, || None));
        assert!(!manager.may(&moving(), || None));
        assert_eq!(allowed(&manager, [moving()], "orders.a"), [true]);
        assert_eq!(allowed(&manager, [moving()], "invoices"), [false]);
        assert_eq!(allowed(&observer, [moving()], "orders"), [false]);
    }

    #[test]
    fn admins_do_everything_and_strangers_nothing() {
        let admin = caller(2, Principal::default());
        assert_eq!(admin.to_string(), "admin ops");
        assert_eq!(allowed(&admin, queries(), "orders"), [true; 8]);
        assert_eq!(allowed(&admin, changes("orders"), "orders"), [true; 5]);
        assert_eq!(allowed(&admin, administration(), "orders"), [true; 4]);
        assert!(admin.may(&changes("orders")[3], || None));
        assert_eq!(allowed(&admin, [moving()], "__catalog"), [true]);
        // Except with the topics of the brokers.
        let internal = allowed(&admin, changes("__catalog"), "__catalog");
        assert_eq!(internal, [false; 5]);

        let stranger = caller(9, Principal::default());
        assert_eq!(allowed(&stranger, queries(), "orders"), [false; 8]);
        assert_eq!(allowed(&stranger, administration(), "orders"), [false; 4]);
        // An endpoint of a trusted network takes any identity.
        let trusted = Caller::new(None, b"console");
        assert_eq!(allowed(&trusted, administration(), "orders"), [true; 4]);
        assert_eq!(trusted.to_string(), "admin");
    }
}
