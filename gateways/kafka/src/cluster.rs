//! The cluster as Kafka clients see it: one Kafka broker per gateway, and
//! the gateway beside a partition's Ozzy leader as that partition's leader.
//! Every gateway reads the same leaders from the SDK, so every gateway
//! gives the same answer.

mod brokers;

pub use brokers::Brokers;

use crate::altering::{Alter, Altered};
use crate::api::{error, sentinel};
use crate::batch;
use crate::catalog::{Catalog, Class};
use crate::configs;
use crate::fetch::{Asked, Listed};
use crate::metadata::{Partition, Request, Response, Topic};
use crate::produce::{self, Appended};
use crate::rights::Rights;
use crate::routes::Routes;
use crate::topics::{Create, Created, Delete, Deleted, Grow, Grown};
use crate::writers::{Admitted, Led, Producing, Writers};
use ozzy::{
    BrokerLinkError, BrokerLinks, MessageId, NodeId, Offset, ReaderStart, TopicCheckpoint, TopicId,
    TopicReader, TopicReaderConfig, TopicReaderError, admin::Admin, nack, replicated::TopicRoutes,
};
use ozzy_proto::access::TopicRight;
use std::time::Duration;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

/// Where a gateway reader starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// At this offset.
    Offset(i64),
    /// At the first record the partition keeps.
    Earliest,
    /// At the partition's end.
    Latest,
    /// At the first record appended at or after these Unix milliseconds.
    Timestamp(i64),
}

/// A reader of one partition whose subscription the brokers accepted,
/// with the gateway reader slot it holds.
#[derive(Debug)]
pub struct Reading<'c> {
    /// The reader.
    pub reader: TopicReader,
    /// The partition it reads.
    pub partition: u32,
    _slot: SemaphorePermit<'c>,
}

/// What a gateway knows of the deployment before it asks a broker.
#[derive(Debug, Clone)]
pub struct View {
    /// The cluster's ID, as Kafka clients are told.
    pub cluster: String,
    /// The broker this gateway runs beside.
    pub local: NodeId,
    /// Each broker and the `host:port` of the gateway beside it. A
    /// broker's position is its Kafka node ID, so the order must be the
    /// same on every gateway.
    pub gateways: Vec<(NodeId, String)>,
    /// The topics of the deployment, with their configs.
    pub topics: Vec<(String, configs::Topic)>,
    /// What topics created at run time have.
    pub class: Class,
    /// Topics whose routes stay cached.
    pub cached_topics: usize,
    /// How long a Metadata answer waits for leaders that are not known yet.
    pub leader_wait: Duration,
}

/// Why a [`View`] cannot serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewError {
    /// A gateway address is not `host:port`.
    Address(String),
    /// The gateway's own broker is not among the gateways.
    Local,
}

impl std::fmt::Display for ViewError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Address(address) => write!(f, "gateway address {address} is not host:port"),
            Self::Local => f.write_str("the gateway's own broker has no kafka endpoint"),
        }
    }
}

impl std::error::Error for ViewError {}

/// Partition `index` of the topic `routes` lead to, as a number.
fn number(routes: &TopicRoutes, index: i32) -> Result<u32, i16> {
    let count = routes.metadata().partition_count();
    let number = u32::try_from(index).ok();
    let number = number.filter(|number| (*number as usize) < count);
    number.ok_or(error::UNKNOWN_TOPIC_OR_PARTITION)
}

/// The admitted batches of one Produce request, each partition's or the
/// Kafka code it was refused with.
#[derive(Debug)]
pub struct Produced<'c, 'a> {
    cluster: &'c Cluster,
    /// Whether the producer wants an answer: not with `acks=0`.
    answered: bool,
    deadline: Instant,
    topics: Vec<(&'a str, Admissions)>,
}

/// Each partition's index and its admitted batch, or the Kafka code it
/// was refused with.
type Admissions = Vec<(i32, Result<Admitted, i16>)>;

impl<'a> Produced<'_, 'a> {
    /// Whether a producer that wants no answer had a partition refused.
    pub fn refused_unanswered(&self) -> bool {
        let refused = |(_, admitted): &(i32, Result<Admitted, i16>)| admitted.is_err();
        !self.answered && (self.topics.iter()).any(|(_, partitions)| partitions.iter().any(refused))
    }

    /// Wait for the brokers to confirm every admitted batch, until the
    /// request's timeout. `None` when the producer wants no answer: its
    /// batches still hold their decoded bytes until they are confirmed.
    pub async fn answer(self) -> Option<Vec<(&'a str, Vec<Appended>)>> {
        let answered = self.answered;
        let mut answer = Vec::with_capacity(self.topics.len());
        for (name, partitions) in self.topics {
            let mut appended = Vec::with_capacity(partitions.len());
            for (index, admitted) in partitions {
                let confirmed = match admitted {
                    Ok(admitted) => {
                        let writers = &self.cluster.writers;
                        Self::confirmed(writers, name, &admitted, self.deadline).await
                    }
                    Err(code) => Err(code),
                };
                appended.push(Appended {
                    index,
                    error: confirmed.err().unwrap_or(error::NONE),
                    base_offset: confirmed.unwrap_or(sentinel::NO_OFFSET),
                });
            }
            answer.push((name, appended));
        }
        answered.then_some(answer)
    }

    /// Wait for one partition's confirmation. Gives its first offset.
    async fn confirmed(
        writers: &Writers,
        name: &str,
        admitted: &Admitted,
        deadline: Instant,
    ) -> Result<i64, i16> {
        match tokio::time::timeout_at(deadline, admitted.confirmed()).await {
            Ok(Ok(base)) => Ok(base),
            Ok(Err(failure)) => {
                writers.close(name, admitted, &failure);
                Err(error::REQUEST_TIMED_OUT)
            }
            // The records stay with the writer. Their outcome is unknown.
            Err(_) => Err(error::REQUEST_TIMED_OUT),
        }
    }
}

/// Answers questions about the cluster from the SDK's links.
#[derive(Debug)]
pub struct Cluster {
    links: BrokerLinks,
    brokers: Brokers,
    catalog: Catalog,
    routes: Routes,
    leader_wait: Duration,
    writers: Writers,
    readers: Semaphore,
}

impl Cluster {
    /// A cluster view over `links` that appends as `producing` says and
    /// keeps at most `readers` partition readers open at once. Topics are
    /// listed, created, and deleted at run time through `admin`.
    pub fn new(
        links: BrokerLinks,
        view: View,
        admin: Option<Admin>,
        producing: Producing,
        readers: usize,
    ) -> Result<Self, ViewError> {
        let brokers = Brokers::new(links.clone(), &view.gateways, view.local, view.cluster)?;
        Ok(Self {
            writers: Writers::new(links.clone(), producing),
            routes: Routes::new(links.clone(), view.cached_topics),
            links,
            brokers,
            catalog: Catalog::new(view.topics, admin, view.class),
            leader_wait: view.leader_wait,
            readers: Semaphore::new(readers.min(Semaphore::MAX_PERMITS)),
        })
    }

    /// The configs of each resource `asked` names.
    pub async fn configs<'a>(
        &self,
        asked: &[configs::Resource<'a>],
        rights: &Rights,
    ) -> Vec<configs::Described<'a>> {
        let topics = asked
            .iter()
            .filter(|resource| resource.kind == configs::TOPIC && rights.knows(resource.name));
        let names: Vec<&str> = topics.map(|resource| resource.name).collect();
        let found = self.catalog.configs(&names).await;
        let topic = |name: &str| {
            let position = names.iter().position(|named| *named == name);
            let position = position.ok_or(error::TOPIC_AUTHORIZATION_FAILED)?;
            found[position].ok_or(error::UNKNOWN_TOPIC_OR_PARTITION)
        };
        configs::describe(asked, topic, self.brokers.local())
    }

    /// Change the configs of the resources `asked` names.
    pub async fn alter_configs<'a>(&self, asked: &Alter<'a>, rights: &Rights) -> Vec<Altered<'a>> {
        self.catalog.alter(asked, rights).await
    }

    /// Create the topics `asked` names.
    pub async fn create_topics<'a>(&self, asked: &Create<'a>, rights: &Rights) -> Vec<Created<'a>> {
        self.catalog.create(asked, rights).await
    }

    /// Delete the topics `asked` names, and forget their routes and
    /// writers, so a topic created later under a name gets its own.
    pub async fn delete_topics(&self, asked: &Delete<'_>, rights: &Rights) -> Vec<Deleted> {
        let deleted = self.catalog.delete(asked, rights).await;
        let gone = deleted.iter().filter(|topic| topic.error == error::NONE);
        for topic in gone {
            let Some(name) = topic.name.as_deref() else {
                continue;
            };
            self.routes
                .forget(name, TopicId::from_bytes(topic.id))
                .await;
            self.writers.forget_topic(name);
        }
        deleted
    }

    /// Give the topics `asked` names more partitions.
    pub async fn create_partitions<'a>(&self, asked: &Grow<'a>, rights: &Rights) -> Vec<Grown<'a>> {
        let grown = self.catalog.grow(asked, rights).await;
        for topic in &grown {
            self.routes.evict(topic.name);
        }
        grown
    }

    /// Every gateway as a Kafka broker.
    pub const fn brokers(&self) -> &Brokers {
        &self.brokers
    }

    /// Answer a Metadata request. A topic the client has no right on is
    /// refused by name, whether or not it exists, and not listed.
    pub async fn metadata(&self, request: &Request<'_>, rights: &Rights) -> Response<'_> {
        let names: Vec<String> = if let Some(names) = &request.topics {
            names.iter().map(|name| (*name).to_owned()).collect()
        } else {
            let mut names = self.catalog.names().await;
            names.retain(|name| rights.knows(name));
            names
        };
        // Listing the names may have waited for the broker.
        let deadline = Instant::now() + self.leader_wait;
        let mut topics = Vec::with_capacity(names.len());
        for name in names {
            let found = if rights.knows(&name) {
                self.topic(&name, deadline).await
            } else {
                Err(error::TOPIC_AUTHORIZATION_FAILED)
            };
            let (error, partitions) = match found {
                Ok(partitions) => (error::NONE, partitions),
                Err(error) => (error, Vec::new()),
            };
            topics.push(Topic {
                error,
                name,
                partitions,
            });
        }
        Response {
            nodes: self.brokers.nodes(),
            topics,
        }
    }

    /// The partitions of topic `name` with their leaders. Waits until
    /// `deadline` for leaders that are not known yet, then answers with
    /// what it has.
    async fn topic(&self, name: &str, deadline: Instant) -> Result<Vec<Partition>, i16> {
        let routes = self.routes.get_by(name, deadline).await?;
        let count = routes.metadata().partition_count() as u32;
        loop {
            let generation = routes.generation();
            let Ok(partitions) = (0..count)
                .map(|number| self.partition(&routes, number))
                .collect::<Result<Vec<_>, _>>()
            else {
                // The topic may be gone, or another of its name took its
                // place. The next request resolves the name again.
                self.routes.evict(name);
                return Err(error::LEADER_NOT_AVAILABLE);
            };
            if partitions.iter().all(|partition| partition.leader >= 0) {
                return Ok(partitions);
            }
            let changed = routes.changed_after(generation);
            if !matches!(tokio::time::timeout_at(deadline, changed).await, Ok(Ok(()))) {
                return Ok(partitions);
            }
        }
    }

    /// Partition `number` as the routes show it now.
    fn partition(&self, routes: &TopicRoutes, number: u32) -> Result<Partition, BrokerLinkError> {
        routes.interest(number)?;
        let route = routes.route(number)?;
        let leader = route.as_ref().and_then(|route| route.leader);
        let leader = leader.map_or(sentinel::NO_NODE, |leader| self.brokers.id(leader));
        let members = route.as_ref().map(|route| &*route.members);
        Ok(Partition {
            error: if leader < 0 {
                error::LEADER_NOT_AVAILABLE
            } else {
                error::NONE
            },
            index: i32::try_from(number).unwrap_or(i32::MAX),
            leader,
            // An election view is what Kafka calls a leader epoch.
            epoch: route.as_ref().map_or(sentinel::NO_EPOCH, |route| {
                i32::try_from(route.view).unwrap_or(i32::MAX)
            }),
            replicas: (members.unwrap_or_default().iter())
                .map(|member| self.brokers.id(*member))
                .filter(|id| *id >= 0)
                .collect(),
        })
    }

    /// Admit every partition's batch of a Produce request, in request
    /// order. [`Produced::answer`] waits for the brokers to confirm them.
    pub async fn produce<'a>(
        &self,
        request: &produce::Request<'a>,
        rights: &Rights,
    ) -> Produced<'_, 'a> {
        let deadline = self.writers.deadline(request.timeout_ms);
        let refused = match request.acks {
            _ if request.transactional => Some(error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
            sentinel::ACKS_ALL..=1 => None,
            _ => Some(error::INVALID_REQUIRED_ACKS),
        };
        let mut topics = Vec::with_capacity(request.topics.len());
        for (name, asked) in &request.topics {
            let allowed = rights.allows(TopicRight::Write, name);
            let refused = refused.or((!allowed).then_some(error::TOPIC_AUTHORIZATION_FAILED));
            let mut partitions = Vec::with_capacity(asked.len());
            for partition in asked {
                let admitted = match refused {
                    Some(code) => Err(code),
                    None => self.admit(name, partition, deadline).await,
                };
                partitions.push((partition.index, admitted));
            }
            topics.push((*name, partitions));
        }
        Produced {
            cluster: self,
            answered: request.acks != 0,
            deadline,
            topics,
        }
    }

    /// Check and admit one partition's records. Only the gateway beside
    /// the partition's leader takes them.
    async fn admit(
        &self,
        name: &str,
        partition: &produce::Partition<'_>,
        deadline: Instant,
    ) -> Result<Admitted, i16> {
        let read = batch::batches(partition.records.unwrap_or_default());
        let batches = read.map_err(batch::Invalid::code)?;
        // Kafka takes one batch per partition and request too.
        let [batch] = &batches[..] else {
            return Err(error::INVALID_RECORD);
        };
        let led = self.led(name, partition.index, deadline).await?;
        self.writers.admit(name, led, batch, deadline).await
    }

    /// Partition `index` of topic `name`, if this gateway's broker leads it.
    /// Waits a moment for a leader that is not known yet.
    async fn led(&self, name: &str, index: i32, deadline: Instant) -> Result<Led, i16> {
        let deadline = deadline.min(Instant::now() + self.leader_wait);
        let routes = self.routes.get_by(name, deadline).await?;
        let number = number(&routes, index)?;
        loop {
            let generation = routes.generation();
            let Ok(partition) = self.partition(&routes, number) else {
                self.routes.evict(name);
                return Err(error::LEADER_NOT_AVAILABLE);
            };
            if partition.leader == self.brokers.local() {
                let partitions = routes.metadata().partition_count();
                return Ok(Led { number, partitions });
            }
            if partition.leader >= 0 {
                return Err(error::NOT_LEADER_OR_FOLLOWER);
            }
            let changed = routes.changed_after(generation);
            if !matches!(tokio::time::timeout_at(deadline, changed).await, Ok(Ok(()))) {
                return Err(error::LEADER_NOT_AVAILABLE);
            }
        }
    }

    /// How long the gateway waits for a leader or a reader's subscription.
    pub const fn leader_wait(&self) -> Duration {
        self.leader_wait
    }

    /// A reader of partition `index` of topic `name` from `start`, once
    /// the brokers accepted its subscription. Waits until `deadline` for a
    /// reader slot and the subscription. Any gateway reads any partition.
    pub async fn reader(
        &self,
        name: &str,
        index: i32,
        start: Start,
        deadline: Instant,
    ) -> Result<Reading<'_>, i16> {
        let slot = tokio::time::timeout_at(deadline, self.readers.acquire()).await;
        let slot = slot.map_err(|_| error::NOT_LEADER_OR_FOLLOWER)?;
        let slot = slot.map_err(|_| error::UNKNOWN_SERVER_ERROR)?;
        let routes = self.routes.get_by(name, deadline).await?;
        let partition = number(&routes, index)?;
        let metadata = routes.metadata();
        let start = match start {
            Start::Offset(offset) => {
                let offset = u64::try_from(offset).map_err(|_| error::OFFSET_OUT_OF_RANGE)?;
                ReaderStart::Checkpoint(TopicCheckpoint {
                    topic: metadata.id(),
                    positions: vec![(partition, Offset::new(offset))],
                })
            }
            Start::Earliest => ReaderStart::Earliest,
            Start::Latest => ReaderStart::Latest,
            Start::Timestamp(at) => ReaderStart::Timestamp(u64::try_from(at).unwrap_or(0)),
        };
        let config = TopicReaderConfig {
            start,
            partitions: Some(vec![partition]),
            ..TopicReaderConfig::default()
        };
        let opened = TopicReader::open(self.links.clone(), name, config);
        let opened = tokio::time::timeout_at(deadline, opened).await;
        let opened = opened.map_err(|_| error::NOT_LEADER_OR_FOLLOWER)?;
        let mut reader = opened.map_err(|failure| self.read_failed(name, &failure))?;
        match tokio::time::timeout_at(deadline, reader.subscribed()).await {
            Err(_) => Err(error::NOT_LEADER_OR_FOLLOWER),
            Ok(Err(failure)) => Err(self.read_failed(name, &failure)),
            Ok(Ok(())) => Ok(Reading {
                reader,
                partition,
                _slot: slot,
            }),
        }
    }

    /// The Kafka code for a reader's failure. A topic that changed under
    /// its name is looked up again next time.
    pub fn read_failed(&self, name: &str, failure: &TopicReaderError) -> i16 {
        let rejected = match failure {
            TopicReaderError::RetentionGap { .. } => return error::OFFSET_OUT_OF_RANGE,
            TopicReaderError::Configuration => nack::code::UNKNOWN_TOPIC,
            TopicReaderError::Broker(BrokerLinkError::Rejected { code, .. }) => *code,
            _ => return error::NOT_LEADER_OR_FOLLOWER,
        };
        match rejected {
            nack::code::BEYOND_END | nack::code::RETENTION_GAP => error::OFFSET_OUT_OF_RANGE,
            nack::code::UNKNOWN_TOPIC => {
                self.routes.evict(name);
                error::UNKNOWN_TOPIC_OR_PARTITION
            }
            // The gateway itself has no right to it.
            nack::code::UNAUTHORIZED => error::TOPIC_AUTHORIZATION_FAILED,
            _ => error::NOT_LEADER_OR_FOLLOWER,
        }
    }

    /// Answer a `ListOffsets` request. The partitions of a topic are
    /// looked up at once.
    pub async fn list_offsets<'a>(
        &self,
        topics: &[(&'a str, Vec<Asked>)],
        rights: &Rights,
    ) -> Vec<(&'a str, Vec<Listed>)> {
        let deadline = Instant::now() + self.leader_wait;
        let mut answered = Vec::with_capacity(topics.len());
        for &(name, ref partitions) in topics {
            let partitions = partitions.iter();
            if !rights.allows(TopicRight::Read, name) {
                let refused =
                    |asked: &Asked| Listed::refused(asked.index, error::TOPIC_AUTHORIZATION_FAILED);
                answered.push((name, partitions.map(refused).collect()));
                continue;
            }
            let listed = partitions.map(|asked| self.list_offset(name, *asked, deadline));
            answered.push((name, futures::future::join_all(listed).await));
        }
        answered
    }

    /// One partition's offset for the time asked: where a reader started
    /// there resolved. Without leader epochs, no epoch is given.
    async fn list_offset(&self, name: &str, asked: Asked, deadline: Instant) -> Listed {
        let no_offset = |error| Listed::refused(asked.index, error);
        let listed = |timestamp, offset| Listed {
            timestamp,
            offset,
            ..no_offset(error::NONE)
        };
        let start = match asked.timestamp {
            sentinel::EARLIEST_TIMESTAMP => Start::Earliest,
            sentinel::LATEST_TIMESTAMP => Start::Latest,
            at if at >= 0 => Start::Timestamp(at),
            _ => return no_offset(error::UNKNOWN_SERVER_ERROR),
        };
        let reading = match self.reader(name, asked.index, start, deadline).await {
            Ok(reading) => reading,
            Err(error) => return no_offset(error),
        };
        let Some(position) = reading.reader.position(reading.partition) else {
            return no_offset(error::NOT_LEADER_OR_FOLLOWER);
        };
        let offset = i64::try_from(position.start.get()).unwrap_or(i64::MAX);
        match start {
            // No record is that new. Kafka answers a found record with its
            // time; the gateway answers with the time asked, which the
            // record's append time is not before.
            Start::Timestamp(_) if position.start >= position.end => no_offset(error::NONE),
            Start::Timestamp(at) => listed(at, offset),
            _ => listed(sentinel::NO_TIMESTAMP, offset),
        }
    }

    /// The answer to an `InitProducerId`: the code and the new ID. The
    /// gateway has no transactions.
    pub fn init_producer(transactional: bool) -> (i16, i64) {
        if transactional {
            (
                error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
                sentinel::NO_PRODUCER_ID,
            )
        } else {
            (error::NONE, Self::producer_id())
        }
    }

    /// A new ID for an idempotent producer: positive and random, so no
    /// two gateways give the same.
    fn producer_id() -> i64 {
        let id = MessageId::new();
        // The half of a UUIDv7 without its time.
        let mut random = [0; 8];
        random.copy_from_slice(&id.as_bytes()[8..]);
        (i64::from_be_bytes(random) & i64::MAX).max(1)
    }
}
