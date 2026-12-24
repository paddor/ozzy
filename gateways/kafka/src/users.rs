//! The users who may sign in: the principals with a password, as the
//! gateway's broker lists them. The catalog holds them, so every gateway of
//! a deployment knows the same users.
//!
//! One task asks the broker and publishes the list. Connection workers and
//! the groups' owner read it. A user keeps the rights it signed in with; its
//! connections close when they change.

use crate::rights::Rights;
use ozzy::admin::{Admin, Principal, PrincipalRow, Reply, Request};
use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};
use tokio::{sync::watch, time::Instant};

/// How often the gateway asks its broker for the principals.
const REFRESH: Duration = Duration::from_secs(1);

/// How long one request waits for its answer.
const ANSWER_WAIT: Duration = Duration::from_secs(5);

/// How long a list holds without an answer. After that nobody is signed in:
/// a right may have been taken away since.
const FRESH: Duration = Duration::from_secs(30);

/// Users by name.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Users(BTreeMap<String, Arc<Principal>>);

impl Users {
    /// The principals of `rows` that have a password.
    pub fn new(rows: impl IntoIterator<Item = PrincipalRow>) -> Self {
        let users = rows.into_iter().map(|row| row.principal);
        let users = users.filter(|principal| principal.password.is_some());
        Self(
            users
                .map(|principal| (principal.name.clone(), Arc::new(principal)))
                .collect(),
        )
    }

    /// The user called `name`.
    pub fn get(&self, name: &str) -> Option<&Arc<Principal>> {
        self.0.get(name)
    }
}

/// The users the broker listed last: none are known before its first answer,
/// nor once its last answer is too old.
type Listed = Option<Arc<Users>>;

/// Where the gateway's threads find the users.
#[derive(Debug, Clone)]
pub struct Directory(watch::Receiver<Listed>);

/// Publishes the users to every [`Directory`].
#[derive(Debug)]
pub struct Publisher(watch::Sender<Listed>);

/// An empty directory and its publisher.
pub fn directory() -> (Publisher, Directory) {
    let (sender, receiver) = watch::channel(None);
    (Publisher(sender), Directory(receiver))
}

impl Directory {
    /// The users known now, or `None` while the gateway cannot tell.
    pub fn users(&self) -> Listed {
        self.0.borrow().clone()
    }

    /// What the user called `name` may do now.
    pub fn rights(&self, name: &str) -> Option<Rights> {
        let users = self.users()?;
        users.get(name).cloned().map(Rights::User)
    }

    /// Completes once `user` is no longer the principal it is now: changed,
    /// removed, or not known to be the same any more.
    pub async fn changed(mut self, user: Arc<Principal>) {
        let same = |listed: &Listed| {
            let current = listed.as_ref().and_then(|users| users.get(&user.name));
            current == Some(&user)
        };
        // Without a publisher the gateway stops.
        let _ = self.0.wait_for(|listed| !same(listed)).await;
    }
}

impl Publisher {
    /// Publish `users`, or that they are not known.
    pub fn publish(&self, users: Option<Users>) {
        self.0.send_if_modified(|listed| {
            let changed = listed.as_deref() != users.as_ref();
            if changed {
                *listed = users.map(Arc::new);
            }
            changed
        });
    }

    /// Keep the directory as the broker behind `admin` lists the principals,
    /// until the future is dropped. `report` gets a line whenever listing
    /// them starts to fail for another reason, or works again.
    pub async fn follow(&self, admin: &Admin, mut report: impl FnMut(&str)) -> Infallible {
        let mut answered = Instant::now();
        let mut failing: Option<String> = None;
        loop {
            let asked = Instant::now();
            let failure = match admin.ask(&Request::Principals, asked + ANSWER_WAIT).await {
                Ok(Reply::Principals(rows)) => {
                    answered = asked;
                    self.publish(Some(Users::new(rows)));
                    None
                }
                Ok(Reply::Error(refusal)) => Some(refusal),
                Ok(_) => Some("the broker answered with another reply".to_owned()),
                Err(unanswered) => Some(unanswered.to_string()),
            };
            if answered.elapsed() >= FRESH {
                self.publish(None);
            }
            if failure != failing {
                match &failure {
                    Some(reason) => report(&format!("cannot list the users: {reason}")),
                    None => report("lists the users again"),
                }
                failing = failure;
            }
            tokio::time::sleep_until(asked + REFRESH).await;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use futures::FutureExt;
    use ozzy::admin::PublicKey;
    use ozzy_proto::access::{Password, TopicRight};

    /// A user with a password and the right to read `topic`.
    pub(crate) fn user(name: &str, password: &str, topic: &str) -> PrincipalRow {
        PrincipalRow {
            version: 0,
            principal: Principal {
                name: name.into(),
                password: Some(Box::new(Password::of(password).unwrap())),
                read: vec![topic.parse().unwrap()],
                ..Principal::default()
            },
        }
    }

    #[test]
    fn a_change_of_the_user_and_no_other_ends_its_session() {
        let (publisher, directory) = directory();
        assert!(directory.users().is_none());
        let (alice, bob) = (user("alice", "a", "orders"), user("bob", "b", "orders"));
        publisher.publish(Some(Users::new([alice.clone(), bob.clone()])));
        let signed_in = directory.users().unwrap().get("alice").unwrap().clone();
        let mut ended = Box::pin(directory.clone().changed(signed_in));
        assert!(ended.as_mut().now_or_never().is_none());
        publisher.publish(Some(Users::new([alice.clone()])));
        assert!(ended.as_mut().now_or_never().is_none());
        let mut narrowed = alice.clone();
        narrowed.principal.read.clear();
        publisher.publish(Some(Users::new([narrowed, bob])));
        assert!(ended.now_or_never().is_some());

        publisher.publish(Some(Users::new([alice])));
        let signed_in = directory.users().unwrap().get("alice").unwrap().clone();
        let ended = directory.clone().changed(signed_in);
        publisher.publish(None);
        assert!(ended.now_or_never().is_some());
        assert_eq!(directory.rights("alice"), None);
    }

    #[test]
    fn a_principal_without_a_password_is_no_user() {
        let mut key_only = user("alice", "a", "orders");
        key_only.principal.password = None;
        assert_eq!(Users::new([key_only]), Users::default());
    }

    fn key(byte: u8) -> PublicKey {
        PublicKey::from_bytes([byte; 32]).unwrap()
    }

    /// A broker with key 1, for the administrator with key 9.
    async fn broker() -> ozzy_sim::broker::Cluster {
        let mode = ozzy_config::DeploymentMode::Single;
        let cluster = ozzy_sim::broker::Cluster::configured(mode, None, |config| {
            for broker in config.brokers.values_mut() {
                broker.public_key = Some(key(1));
                broker.endpoints.admin = Some("inproc://admin".into());
            }
            let admin = ozzy_config::Admin { keys: vec![key(9)] };
            config.admins.insert("ops".into(), admin);
        });
        let cluster = cluster.await;
        cluster.brokers[0].ready().await.unwrap();
        cluster
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_gateway_follows_the_users_its_broker_lists() {
        let cluster = broker().await;
        let context = cluster.runtime.context();
        let connect = async |byte| {
            let node = key(byte).fresh_node_id();
            let admin = Admin::connect_as(context, "inproc://admin", node).await;
            admin.unwrap()
        };
        let (ops, gateway) = (connect(9).await, connect(5).await);
        let set = async |principal, replaces| {
            let request = Request::SetPrincipal {
                principal,
                replaces,
            };
            let reply = ops.ask(&request, Instant::now() + ANSWER_WAIT).await;
            assert_eq!(reply.unwrap(), Reply::PrincipalSet);
        };
        // Without the right to, it learns of nobody.
        let gateways = Principal {
            name: "gateways".into(),
            keys: vec![key(5)],
            observe: true,
            ..Principal::default()
        };
        set(gateways.clone(), None).await;
        set(user("alice", "a", "orders").principal, None).await;
        let (publisher, mut directory) = directory();
        let mut lines = Vec::new();
        let test = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(directory.users().is_none());
            let rows = ops.ask(&Request::Principals, Instant::now() + ANSWER_WAIT);
            let Reply::Principals(rows) = rows.await.unwrap() else {
                panic!("no principals");
            };
            let row = |name: &str| rows.iter().find(|row| row.principal.name == name).unwrap();
            let allowed = Principal {
                gateway: true,
                ..gateways
            };
            set(allowed, Some(row("gateways").version)).await;
            let knows = |listed: &Listed| listed.as_ref().is_some_and(|u| u.get("alice").is_some());
            directory.0.wait_for(knows).await.unwrap();
            assert!(
                directory
                    .rights("alice")
                    .unwrap()
                    .allows(TopicRight::Read, "orders")
            );
            assert_eq!(directory.rights("gateways"), None);
            let request = Request::RemovePrincipal {
                name: "alice".into(),
                replaces: row("alice").version,
            };
            let removed = ops.ask(&request, Instant::now() + ANSWER_WAIT).await;
            assert_eq!(removed.unwrap(), Reply::PrincipalRemoved);
            directory.0.wait_for(|listed| !knows(listed)).await.unwrap();
            assert_eq!(directory.users().unwrap().0, BTreeMap::new());
        };
        tokio::select! {
            never = publisher.follow(&gateway, |line| lines.push(line.to_owned())) => match never {},
            tested = tokio::time::timeout(Duration::from_secs(60), test) => tested.unwrap(),
        }
        assert_eq!(
            lines,
            [
                "cannot list the users: not allowed",
                "lists the users again"
            ]
        );
        gateway.close().await;
        ops.close().await;
        cluster.shutdown().await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_users_are_forgotten_once_the_broker_is_silent_for_too_long() {
        let context = ozzy::Context::new();
        // Nobody answers there.
        let admin = Admin::connect(&context, "inproc://silent").await.unwrap();
        let (publisher, mut directory) = directory();
        publisher.publish(Some(Users::new([user("alice", "a", "orders")])));
        let began = Instant::now();
        let mut lines = 0;
        tokio::select! {
            never = publisher.follow(&admin, |_| lines += 1) => match never {},
            forgotten = directory.0.wait_for(Option::is_none) => drop(forgotten.unwrap()),
        }
        assert!(began.elapsed() >= FRESH, "{:?}", began.elapsed());
        assert!(began.elapsed() <= FRESH + 2 * ANSWER_WAIT);
        assert_eq!(lines, 1);
        admin.close().await;
    }
}
