//! The topics a gateway tells Kafka clients about: the deployment TOML's,
//! and those created at run time, which the admin endpoint of its broker
//! lists. `CreateTopics`, `DeleteTopics`, and changes of configs go there
//! too; the brokers' catalog orders them across the brokers.

use crate::altering::{Alter, Alterable, Altered};
use crate::api::{error, sentinel};
use crate::configs;
use crate::rights::Rights;
use crate::topics::{Creatable, Create, Created, Deletable, Delete, Deleted};
use ozzy::admin::{Admin, Unanswered};
use ozzy_proto::access::TopicRight;
use ozzy_proto::admin::{NewTopic, Reply, Request, TopicOrigin, TopicRow, TopicState, Topics};
use std::{cell::RefCell, time::Duration};
use tokio::time::Instant;

mod class;
pub use class::Class;
use class::Limits;

/// How long a request that only lists topics waits for the broker.
const LIST_WAIT: Duration = Duration::from_secs(2);

/// How long a change of configs waits for the broker: Kafka's requests do not
/// say.
const ALTER_WAIT: Duration = Duration::from_secs(20);

/// Longest wait for a creation or a deletion, whatever the client asks.
const LONGEST_WAIT: Duration = Duration::from_secs(120);

/// Shortest wait: a client that asks not to wait still learns the outcome
/// when it comes quickly.
const SHORTEST_WAIT: Duration = Duration::from_secs(1);

/// How many topics of one name a deletion tries in search of the live one.
const DELETIONS: usize = 3;

/// Why a request failed that the broker answered with another reply.
const UNEXPECTED: &str = "the broker answered with another reply";

/// Kafka's default partition count, `num.partitions`.
const DEFAULT_PARTITIONS: u32 = 1;

/// Longest topic name the brokers take.
const MAX_NAME: usize = 128;

/// A Kafka code and why.
type Refusal = (i16, String);

/// The deployment's topics and the way to those created at run time.
#[derive(Debug)]
pub struct Catalog {
    listed: Vec<(String, configs::Topic)>,
    /// Without it, the gateway creates and lists no topics at run time.
    admin: Option<Admin>,
    class: Class,
    /// The created topics the broker last named, for when it does not
    /// answer.
    known: RefCell<Vec<String>>,
}

impl Catalog {
    /// The topics `listed`, and through `admin` those created at run time.
    pub const fn new(
        listed: Vec<(String, configs::Topic)>,
        admin: Option<Admin>,
        class: Class,
    ) -> Self {
        Self {
            listed,
            admin,
            class,
            known: RefCell::new(Vec::new()),
        }
    }

    /// Every topic's name: the deployment's, then those created at run
    /// time that the broker serves or is creating.
    pub async fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.listed.iter().map(|(name, _)| name.clone()).collect();
        if let Ok(topics) = self.topics(Instant::now() + LIST_WAIT).await {
            let created = topics
                .rows
                .iter()
                .filter(|row| row.origin == TopicOrigin::Created);
            let created = created.filter(|row| live(row)).map(|row| row.name.clone());
            self.known.replace(created.collect());
        }
        names.extend(self.known.borrow().iter().cloned());
        names
    }

    /// The configs of each topic of `names` that exists, asking the broker
    /// once at most.
    pub async fn configs(&self, names: &[&str]) -> Vec<Option<configs::Topic>> {
        let mut held = None;
        let mut found = Vec::with_capacity(names.len());
        for name in names {
            if let Some((_, topic)) = self.listed.iter().find(|(listed, _)| listed == name) {
                found.push(Some(*topic));
                continue;
            }
            if held.is_none() {
                let topics = self.topics(Instant::now() + LIST_WAIT).await;
                held = Some(topics.map(|topics| topics.rows).unwrap_or_default());
            }
            // The deployment's topics the gateway hides, such as its
            // groups topic, stay unknown.
            let row = held
                .iter()
                .flatten()
                .find(|row| row.name == *name && row.origin == TopicOrigin::Created && live(row));
            found.push(row.map(|row| self.class.config(&row.policy)));
        }
        found
    }

    /// Create each topic `asked` names that passes the checks, in order.
    pub async fn create<'a>(&self, asked: &Create<'a>, rights: &Rights) -> Vec<Created<'a>> {
        let deadline = deadline(asked.timeout_ms);
        let refuse_all = |(code, message): Refusal| {
            let refused = |topic: &Creatable<'a>| Created::refused(topic.name, code, &message);
            asked.topics.iter().map(refused).collect()
        };
        let Some(admin) = &self.admin else {
            return refuse_all(no_admin());
        };
        let mut topics = match self.topics(deadline).await {
            Ok(topics) => topics,
            Err(refusal) => return refuse_all(refusal),
        };
        let mut answers = Vec::with_capacity(asked.topics.len());
        for topic in &asked.topics {
            let named = asked.topics.iter().filter(|other| other.name == topic.name);
            let checked = if !rights.allows(TopicRight::Manage, topic.name) {
                Err(not_managed(topic.name))
            } else if named.count() > 1 {
                let message = "the request names the topic twice";
                Err((error::INVALID_REQUEST, message.to_owned()))
            } else {
                self.check(topic, &topics)
            };
            let answer = match checked {
                Err((code, message)) => Created::refused(topic.name, code, message),
                Ok(new) if asked.validate_only => self.created(topic.name, [0; 16], &new),
                Ok(new) => {
                    let request = Request::CreateTopic(new.clone());
                    match admin.ask(&request, deadline).await {
                        Ok(Reply::TopicCreated(id)) => {
                            topics.rows.push(made(*id.as_bytes(), &new));
                            self.created(topic.name, *id.as_bytes(), &new)
                        }
                        Ok(Reply::Error(message)) => self.refused(topic, message).await,
                        Ok(_) => {
                            let message = UNEXPECTED;
                            Created::refused(topic.name, error::UNKNOWN_SERVER_ERROR, message)
                        }
                        Err(unanswered) => {
                            let (code, message) = unanswered_code(unanswered);
                            Created::refused(topic.name, code, message)
                        }
                    }
                }
            };
            answers.push(answer);
        }
        answers
    }

    /// Delete each topic `asked` names, in order. Only topics created at
    /// run time are deleted.
    pub async fn delete<'a>(&self, asked: &Delete<'a>, rights: &Rights) -> Vec<Deleted> {
        let deadline = deadline(asked.timeout_ms);
        let refused = |topic: &Deletable<'a>, (code, message): Refusal| Deleted {
            name: topic.name.map(str::to_owned),
            id: topic.id,
            error: code,
            message: Some(message),
        };
        let topics = match self.topics(deadline).await {
            Ok(topics) => topics,
            Err(refusal) => {
                let all = asked.topics.iter();
                return all.map(|t| refused(t, refusal.clone())).collect();
            }
        };
        let mut answers = Vec::with_capacity(asked.topics.len());
        for topic in &asked.topics {
            let row = match find(&topics.rows, topic, rights) {
                Ok(row) => row.clone(),
                Err(refusal) => {
                    answers.push(refused(topic, refusal));
                    continue;
                }
            };
            let (row, deleted) = self.remove(row, topic, rights, deadline).await;
            let (error, message) = match deleted {
                Ok(()) => (error::NONE, None),
                Err((code, message)) => (code, Some(message)),
            };
            answers.push(Deleted {
                name: Some(row.name),
                id: *row.id.as_bytes(),
                error,
                message,
            });
        }
        answers
    }

    /// Delete the topic of `row`, which `asked` names. A name goes for the
    /// topic that has it now: the broker may still list an earlier one, and
    /// hears of its deletion with this one. The row of the topic last tried,
    /// and how that went.
    async fn remove(
        &self,
        mut row: TopicRow,
        asked: &Deletable<'_>,
        rights: &Rights,
        deadline: Instant,
    ) -> (TopicRow, Result<(), Refusal>) {
        for _ in 0..DELETIONS {
            match self.removed(&row, deadline).await {
                Ok(false) if asked.id == [0; 16] => {}
                removed => return (row, removed.map(drop)),
            }
            let topics = match self.topics(deadline).await {
                Ok(topics) => topics,
                Err(refusal) => return (row, Err(refusal)),
            };
            match find(&topics.rows, asked, rights) {
                Ok(other) if other.id != row.id => row = other.clone(),
                _ => return (row, Ok(())),
            }
        }
        let message = format!("topic {} was created again each time", row.name);
        (row, Err((error::REQUEST_TIMED_OUT, message)))
    }

    /// Have the broker delete the topic of `row`. Whether it was live until
    /// then.
    async fn removed(&self, row: &TopicRow, deadline: Instant) -> Result<bool, Refusal> {
        let admin = self.admin.as_ref().ok_or_else(no_admin)?;
        match admin.ask(&Request::DeleteTopic(row.id), deadline).await {
            Ok(Reply::TopicDeleted { live }) => Ok(live),
            Ok(Reply::Error(message)) => Err((unexplained(&message), message)),
            Ok(_) => Err((error::UNKNOWN_SERVER_ERROR, UNEXPECTED.to_owned())),
            Err(unanswered) => Err(unanswered_code(unanswered)),
        }
    }

    /// Change the configs of each topic `asked` names, in order. Only the
    /// retention of topics created at run time changes.
    pub async fn alter<'a>(&self, asked: &Alter<'a>, rights: &Rights) -> Vec<Altered<'a>> {
        let deadline = Instant::now() + ALTER_WAIT;
        let topics = self.topics(deadline).await;
        let mut answers = Vec::with_capacity(asked.resources.len());
        for one in &asked.resources {
            let named = asked.resources.iter();
            let checked = if named.filter(|other| other.is(one)).count() > 1 {
                let message = "the request names the resource twice";
                Err((error::INVALID_REQUEST, message.to_owned()))
            } else {
                let topics = topics.as_ref().map_err(Clone::clone);
                topics.and_then(|topics| self.altering(one, asked.replaces, topics, rights))
            };
            let changed = match checked {
                Ok(Some(request)) if !asked.validate_only => self.retain(&request, deadline).await,
                // The broker checks a change that is made. It knows topics with
                // segments of their own size.
                Ok(Some(Request::SetRetention { bytes, .. })) => {
                    let taken = self.class.takes(bytes);
                    taken.map_err(|message| (error::INVALID_CONFIG, message))
                }
                checked => checked.map(|_| ()),
            };
            let (error, message) = match changed {
                Ok(()) => (error::NONE, None),
                Err((code, message)) => (code, Some(message)),
            };
            answers.push(Altered {
                error,
                message,
                kind: one.kind,
                name: one.name,
            });
        }
        answers
    }

    /// The request that makes the changes `asked` names, `None` if it names no
    /// limit. The broker may have missed the last change of the topic, so what
    /// it lists says neither what the other limit is nor that this one is set.
    fn altering(
        &self,
        asked: &Alterable<'_>,
        replaces: bool,
        topics: &Topics,
        rights: &Rights,
    ) -> Result<Option<Request>, Refusal> {
        match asked.kind {
            configs::TOPIC => {}
            configs::BROKER => {
                let message = "the deployment sets the configs of brokers";
                return Err((error::POLICY_VIOLATION, message.to_owned()));
            }
            _ => {
                let message = "the gateway changes configs of topics only";
                return Err((error::INVALID_REQUEST, message.to_owned()));
            }
        }
        let topic = Deletable {
            name: Some(asked.name),
            id: [0; 16],
        };
        let row = find(&topics.rows, &topic, rights)?;
        if !live(row) {
            return Err(unknown(asked.name));
        }
        let limits = self.class.altered(asked, replaces)?;
        let request = |Limits { age_secs, bytes }| Request::SetRetention {
            topic: row.id,
            age_secs,
            bytes,
        };
        Ok((limits != Limits::default()).then(|| request(limits)))
    }

    /// Have the broker carry out `request`, a change of a topic's retention.
    async fn retain(&self, request: &Request, deadline: Instant) -> Result<(), Refusal> {
        let admin = self.admin.as_ref().ok_or_else(no_admin)?;
        match admin.ask(request, deadline).await {
            Ok(Reply::RetentionSet) => Ok(()),
            Ok(Reply::Error(message)) => Err((unexplained(&message), message)),
            Ok(_) => Err((error::UNKNOWN_SERVER_ERROR, UNEXPECTED.to_owned())),
            Err(unanswered) => Err(unanswered_code(unanswered)),
        }
    }

    /// Every topic the broker holds, deleted ones included, and the room
    /// for created ones.
    async fn topics(&self, deadline: Instant) -> Result<Topics, Refusal> {
        let admin = self.admin.as_ref().ok_or_else(no_admin)?;
        match admin.ask(&Request::Topics, deadline).await {
            Ok(Reply::Topics(topics)) => Ok(topics),
            Ok(_) => Err((error::UNKNOWN_SERVER_ERROR, UNEXPECTED.to_owned())),
            Err(unanswered) => Err(unanswered_code(unanswered)),
        }
    }

    /// The topic `topic` asks for, if the deployment can create it besides
    /// `topics`.
    fn check(&self, topic: &Creatable<'_>, topics: &Topics) -> Result<NewTopic, Refusal> {
        let invalid = |code, message: &str| Err((code, message.to_owned()));
        if !valid_name(topic.name) {
            let message = "a topic name is 1 to 128 bytes of a-z, 0-9, '.', '_' and '-', \
                           starting with a letter or digit";
            return invalid(error::INVALID_TOPIC_EXCEPTION, message);
        }
        if topics
            .rows
            .iter()
            .any(|row| row.name == topic.name && live(row))
        {
            let message = format!("topic {} exists", topic.name);
            return Err((error::TOPIC_ALREADY_EXISTS, message));
        }
        let partitions = match topic.partitions {
            sentinel::NO_PARTITIONS => DEFAULT_PARTITIONS,
            count => match u32::try_from(count) {
                Ok(count) if count > 0 => count,
                _ => return invalid(error::INVALID_PARTITIONS, "a topic has a partition or more"),
            },
        };
        let replicas = self.class.replicas;
        if topic.replication != sentinel::NO_REPLICATION && topic.replication != replicas {
            let message = format!("each of the {replicas} brokers holds every partition");
            return Err((error::INVALID_REPLICATION_FACTOR, message));
        }
        if topic.assigned {
            let message = "the brokers place partitions themselves";
            return invalid(error::INVALID_REPLICA_ASSIGNMENT, message);
        }
        let policy = self.class.with(&topic.configs);
        let policy = policy.map_err(|message| (error::INVALID_CONFIG, message))?;
        room(topics, partitions)?;
        Ok(NewTopic {
            name: topic.name.to_owned(),
            partitions,
            policy,
        })
    }

    /// The answer for a topic the broker refused with `message`: one of
    /// the checks, if the topics changed since, or the broker's reason.
    async fn refused<'a>(&self, topic: &Creatable<'a>, message: String) -> Created<'a> {
        let topics = self.topics(Instant::now() + LIST_WAIT).await;
        match topics.map(|topics| self.check(topic, &topics)) {
            Ok(Err((code, why))) | Err((code, why)) => Created::refused(topic.name, code, why),
            Ok(Ok(_)) => Created::refused(topic.name, unexplained(&message), message),
        }
    }

    /// The answer for a topic created as `new`, with `id`.
    fn created<'a>(&self, name: &'a str, id: [u8; 16], new: &NewTopic) -> Created<'a> {
        Created {
            name,
            id,
            error: error::NONE,
            message: None,
            partitions: i32::try_from(new.partitions).unwrap_or(i32::MAX),
            replication: self.class.replicas,
            configs: Some(self.class.config(&new.policy).entries()),
        }
    }
}

/// The Kafka code of a refusal the checks did not foresee. The admin
/// endpoint tells why in words only; a busy broker asks to try again.
fn unexplained(message: &str) -> i16 {
    if message.ends_with(BUSY) {
        error::REQUEST_TIMED_OUT
    } else if message.contains(INVALID) {
        error::INVALID_CONFIG
    } else {
        error::UNKNOWN_SERVER_ERROR
    }
}

/// How the broker ends a refusal to try again later.
const BUSY: &str = "is busy";

/// How the broker tells that a topic cannot be as its configs say.
const INVALID: &str = ": invalid ";

/// A topic that is served or on its way: not being deleted, nor deleted.
fn live(row: &TopicRow) -> bool {
    matches!(row.state, TopicState::Creating | TopicState::Ready)
}

/// Whether the deployment has room for one more created topic with
/// `partitions`, besides `topics`.
fn room(topics: &Topics, partitions: u32) -> Result<(), Refusal> {
    let (max_topics, max_partitions) = (topics.max_topics, u64::from(topics.max_partitions));
    let refused = |message: String| Err((error::POLICY_VIOLATION, message));
    if max_topics == 0 {
        return refused("the deployment creates no topics at run time".into());
    }
    let created = topics
        .rows
        .iter()
        .filter(|row| row.origin == TopicOrigin::Created);
    let created: Vec<_> = created.collect();
    if created.len() >= max_topics as usize {
        return refused(format!(
            "the deployment holds its {max_topics} created topics"
        ));
    }
    let used: u64 = created.iter().map(|row| u64::from(row.partitions)).sum();
    if used + u64::from(partitions) > max_partitions {
        let free = max_partitions.saturating_sub(used);
        return refused(format!(
            "{free} of {max_partitions} partitions for created topics are free"
        ));
    }
    Ok(())
}

/// The row of a topic just created, until the broker is asked again.
fn made(id: [u8; 16], new: &NewTopic) -> TopicRow {
    TopicRow {
        id: ozzy::TopicId::from_bytes(id),
        name: new.name.clone(),
        partitions: new.partitions,
        origin: TopicOrigin::Created,
        state: TopicState::Creating,
        policy: new.policy,
    }
}

/// Why a client without the right to does not manage topic `name`.
fn not_managed(name: &str) -> Refusal {
    let message = format!("no right to manage topic {name}");
    (error::TOPIC_AUTHORIZATION_FAILED, message)
}

/// Why nothing is done to a topic `name` that there is not.
fn unknown(name: &str) -> Refusal {
    let message = format!("no topic {name}");
    (error::UNKNOWN_TOPIC_OR_PARTITION, message)
}

/// The topic `topic` names among `rows`, by ID if it gives one, if a client
/// with `rights` may manage it. The ID of a topic it has no right on counts
/// as no topic's.
fn find<'r>(
    rows: &'r [TopicRow],
    topic: &Deletable<'_>,
    rights: &Rights,
) -> Result<&'r TopicRow, Refusal> {
    let refused = |name: &&str| !rights.allows(TopicRight::Manage, name);
    if let Some(name) = topic.name.filter(refused) {
        return Err(not_managed(name));
    }
    let named = |row: &&TopicRow| {
        let named = topic.id == [0; 16] && topic.name.is_some_and(|name| row.name == name);
        named || (*row.id.as_bytes() == topic.id && rights.knows(&row.name))
    };
    // A deleted topic may have had the name before.
    let row = rows.iter().filter(named).max_by_key(|row| live(row));
    let row = row.ok_or_else(|| match topic.name {
        _ if topic.id != [0; 16] => (error::UNKNOWN_TOPIC_ID, "no topic has that ID".into()),
        Some(name) => unknown(name),
        None => (error::INVALID_REQUEST, "the request names no topic".into()),
    })?;
    if refused(&&*row.name) {
        return Err(not_managed(&row.name));
    }
    if row.origin == TopicOrigin::Configured {
        let message = format!(
            "topic {} is the deployment's; only created topics change or go",
            row.name
        );
        return Err((error::POLICY_VIOLATION, message));
    }
    Ok(row)
}

/// Whether `name` is a topic name both Kafka and the brokers take.
fn valid_name(name: &str) -> bool {
    let first = name.bytes().next();
    (1..=MAX_NAME).contains(&name.len())
        && first.is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_.".contains(&byte)
        })
}

/// When a creation or deletion that the client waits `timeout_ms` for is
/// given up.
fn deadline(timeout_ms: i32) -> Instant {
    let asked = Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(0));
    Instant::now() + asked.clamp(SHORTEST_WAIT, LONGEST_WAIT)
}

fn no_admin() -> Refusal {
    let message = "the gateway's broker has no admin endpoint";
    (error::POLICY_VIOLATION, message.to_owned())
}

fn unanswered_code(unanswered: Unanswered) -> Refusal {
    let message = match unanswered {
        Unanswered::Unreachable => "the gateway's broker is not reachable",
        Unanswered::Busy => "the gateway has too many admin requests waiting",
        Unanswered::TimedOut => "no answer from the broker in time; it may still finish",
        Unanswered::Invalid => "the request does not fit the admin protocol",
    };
    let code = match unanswered {
        Unanswered::Invalid => error::INVALID_REQUEST,
        _ => error::REQUEST_TIMED_OUT,
    };
    (code, message.to_owned())
}

#[cfg(test)]
mod tests;
