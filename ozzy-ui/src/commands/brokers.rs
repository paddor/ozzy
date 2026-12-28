//! The brokers a command can ask.

use crate::{
    client::{REPLY_TIMEOUT, why},
    cluster::{Cluster, Link, Member},
    reading::Reader,
};
use ozzy::admin::{Address, Admin, Reply, Request};
use std::time::Duration;
use tokio::time::Instant;

/// How often to look whether a broker is connected.
const LOOK: Duration = Duration::from_millis(5);
/// How long to ask again for what an election, a busy journal, or a shard that
/// is late leaves open.
const OPEN: Duration = Duration::from_secs(5);
/// Rest before asking again.
const REST: Duration = Duration::from_millis(50);

/// Clients of the brokers a command may ask.
#[derive(Debug)]
pub struct Brokers {
    brokers: Vec<Broker>,
    /// Reads their records, if their endpoints for that are known.
    reader: Option<Reader>,
}

#[derive(Debug)]
struct Broker {
    name: String,
    endpoint: String,
    admin: Admin,
}

impl Brokers {
    /// Connect to `brokers`, each with its name.
    ///
    /// # Errors
    ///
    /// Fails when an endpoint is not one OMQ can connect to.
    pub async fn connect(
        context: &ozzy::Context,
        brokers: Vec<(String, Address)>,
    ) -> Result<Self, String> {
        let mut connected = Vec::with_capacity(brokers.len());
        for (name, address) in brokers {
            let endpoint = address.endpoint.clone();
            let admin = Admin::connect(context, address).await;
            let admin = admin.map_err(|error| format!("{endpoint}: {error}"))?;
            connected.push((name, endpoint, admin));
        }
        Ok(Self::new(connected))
    }

    /// Ask through these clients: each broker's name, endpoint, and client.
    pub fn new(brokers: Vec<(String, String, Admin)>) -> Self {
        let brokers = brokers.into_iter();
        let broker = |(name, endpoint, admin)| Broker {
            name,
            endpoint,
            admin,
        };
        Self {
            brokers: brokers.map(broker).collect(),
            reader: None,
        }
    }

    /// Read records through `reader`.
    #[must_use]
    pub fn reading(mut self, reader: Option<Reader>) -> Self {
        self.reader = reader;
        self
    }

    pub(super) const fn reader(&self) -> Option<&Reader> {
        self.reader.as_ref()
    }

    /// The client of the broker at `position`.
    pub(super) fn at(&self, position: usize) -> &Admin {
        &self.brokers[position].admin
    }

    /// The first broker that answers. One that hangs stays connected, as OMQ
    /// speaks for it.
    pub(super) async fn any(&self) -> Result<&Admin, String> {
        let deadline = Instant::now() + REPLY_TIMEOUT;
        let answering = self.brokers.iter().map(|broker| {
            Box::pin(async move {
                // A refusal is an answer too: not everyone may ask this.
                let answer = broker.admin.ask(&Request::Topics, deadline).await;
                answer.map(|_| &broker.admin)
            })
        });
        if let Ok((admin, _)) = futures::future::select_ok(answering).await {
            return Ok(admin);
        }
        let mut hang = Vec::new();
        for broker in &self.brokers {
            if broker.admin.connected().await {
                hang.push(broker.endpoint.as_str());
            }
        }
        if hang.is_empty() {
            return Err(self.unreachable());
        }
        let wait = REPLY_TIMEOUT.as_secs();
        Err(format!("no reply from {} in {wait} s", hang.join(" or ")))
    }

    /// Wait for a broker to connect.
    async fn connected(&self) -> Result<(), String> {
        let deadline = Instant::now() + REPLY_TIMEOUT;
        loop {
            for broker in &self.brokers {
                if broker.admin.connected().await {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(self.unreachable());
            }
            tokio::time::sleep(LOOK).await;
        }
    }

    fn unreachable(&self) -> String {
        let endpoints = self.brokers.iter().map(|one| one.endpoint.as_str());
        let endpoints: Vec<_> = endpoints.collect();
        format!("not connected to {}", endpoints.join(" or "))
    }

    /// Every broker, none of which has said anything yet.
    pub(super) fn cluster(&self) -> Cluster {
        let brokers = self.brokers.iter();
        Cluster::new(brokers.map(|one| (one.name.clone(), one.endpoint.clone())))
    }

    /// Ask every broker all that `cluster` wants to know and `more`, at the
    /// same time. One that is not there gets some time to connect, but only
    /// when it is asked first. One that leaves a request unanswered is asked
    /// nothing else. All of it takes [`REPLY_TIMEOUT`] at most: a Prometheus
    /// server waits 10 s for the answers of every broker.
    pub(super) async fn ask_all(&self, cluster: &mut Cluster, more: &[Request]) {
        let deadline = Instant::now() + REPLY_TIMEOUT;
        let asked = self.brokers.iter().zip(&mut cluster.members);
        let asked = asked.map(async |(broker, member)| {
            if member.link != Link::Connecting || member.error().is_some() {
                member.connected(broker.admin.connected().await);
                if !matches!(member.link, Link::Up | Link::Silent) {
                    return;
                }
            }
            let requests = member.facts.requests();
            for request in requests.iter().chain(more) {
                match broker.admin.ask(request, deadline).await {
                    Ok(Reply::Error(refusal)) => member.refused(refusal),
                    Ok(reply) => drop(member.take(reply)),
                    Err(unanswered) => {
                        member.connected(broker.admin.connected().await);
                        return member.unanswered(why(unanswered, REPLY_TIMEOUT));
                    }
                }
            }
        });
        futures::future::join_all(asked).await;
    }

    /// What every broker says now, also to `more`.
    ///
    /// # Errors
    ///
    /// Says why no broker, or not every one that is there, answered.
    pub(super) async fn observe(&self, more: &[Request]) -> Result<Cluster, String> {
        self.connected().await?;
        let mut cluster = self.cluster();
        self.ask_all(&mut cluster, more).await;
        let failed = |member: &Member| {
            let error = member.error()?;
            let there = matches!(member.link, Link::Up | Link::Silent);
            there.then(|| format!("{}: {error}", member.name()))
        };
        match cluster.members.iter().find_map(failed) {
            Some(error) => Err(error),
            None => Ok(cluster),
        }
    }

    /// What every broker says once `open` finds nothing open in it. Asks again
    /// for a while, and then also returns what is still open.
    ///
    /// # Errors
    ///
    /// As [`Self::observe`].
    pub(super) async fn settled(
        &self,
        open: impl Fn(&Cluster) -> Vec<String>,
    ) -> Result<(Cluster, Vec<String>), String> {
        let mut cluster = self.observe(&[]).await?;
        let deadline = Instant::now() + OPEN;
        loop {
            let left = open(&cluster);
            if left.is_empty() || Instant::now() >= deadline {
                return Ok((cluster, left));
            }
            tokio::time::sleep(REST).await;
            self.ask_all(&mut cluster, &[]).await;
        }
    }

    /// Close every client.
    pub async fn close(self) {
        for broker in self.brokers {
            broker.admin.close().await;
        }
    }
}

/// The reply to `request` within `wait`, or what the broker refused.
pub(super) async fn ask(admin: &Admin, request: &Request, wait: Duration) -> Result<Reply, String> {
    match admin.ask(request, Instant::now() + wait).await {
        Ok(Reply::Error(refusal)) => Err(refusal),
        Ok(reply) => Ok(reply),
        Err(error) => Err(error.to_string()),
    }
}

/// The reply to a `request` that changes nothing.
pub(super) async fn observe(admin: &Admin, request: &Request) -> Result<Reply, String> {
    ask(admin, request, REPLY_TIMEOUT).await
}
