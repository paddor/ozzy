//! One gateway beside one broker: its bounds, and its links and state
//! assembled from [`Settings`].
//!
//! Besides the SDK's threads, a gateway runs threads of its own. Each
//! connection worker serves the connections handed to it, with a
//! [`Cluster`] of its own: routes, writers, and readers. One owner keeps
//! the consumer groups, and the workers send it their group requests. The
//! thread that serves the gateway accepts connections and hands each to a
//! worker in turn; a connection stays with its worker. It also follows the
//! users and the TLS certificate, if users sign in.

mod entrance;
mod threads;

use crate::cluster::{Brokers, Cluster, View};
use crate::coordinator::Limits;
use crate::declared::Declared;
use crate::groups::answering::{Answering, Bound, Bounds};
use crate::groups::{Groups, asking::Asking};
use crate::leading::Keeping;
use crate::server::signin::Signing;
use crate::transactions::{COPIES, Rules, Transactions, ledger};
use crate::writing::Sending;
use crate::{Settings, server, tls::Files, users::Directory, writers::Producing};
use entrance::Entrance;
use ozzy::{
    BrokerLinkError, BrokerLinks, Endpoint, NodeId, RetryPolicy, SharedTopicWriterConfig,
    WriterRuntime,
    admin::{Address, Admin},
    client::{Batching, Compression, Config},
};
use std::{convert::Infallible, error::Error, io, num::NonZeroUsize, time::Duration};
use threads::Threads;
use tokio::{net::TcpListener, sync::mpsc};

/// Largest APPEND packet and record the gateway's links carry.
const PACKET_BYTES: usize = 1024 * 1024;

/// Records one APPEND or one delivery carries.
const RECORDS: usize = 1024;

/// Parts one APPEND or one delivery carries: a Kafka record is kept as
/// three, so fewer would cut every packet short.
const PARTS: usize = 3 * RECORDS;

/// Unconfirmed bytes the writers of one topic hold before its producers
/// wait, over every worker.
const PENDING_BYTES: usize = 64 * 1024 * 1024;

/// Most bytes one Kafka batch takes decoded.
const BATCH_BYTES: usize = 8 * 1024 * 1024;

/// Most records in one Kafka batch.
const BATCH_RECORDS: usize = 32 * 1024;

/// Partition readers the gateway keeps open at once, over every
/// connection. Fetch and `ListOffsets` take them.
const READERS: usize = 1024;

/// Messages each reader queues per broker. A reader holds at most twice
/// as many frames, plus five.
const READER_QUEUE: usize = 4;

/// Decoded batch bytes the gateway holds until their records are
/// confirmed.
const DECODED_BYTES: usize = 64 * 1024 * 1024;

/// Writers of a partition besides the workers' in a gateway with transactions:
/// one that brings them to their topics, and one of the topic that keeps them.
const TRANSACTIONAL: usize = 2;

/// How the gateway keeps the partitions of a topic of its own, writing them as
/// `writer` says and looking after them every `sweep`.
fn keeping(writer: &SharedTopicWriterConfig, sweep: Duration) -> Keeping {
    Keeping {
        sending: Sending {
            writer: writer.clone(),
            retry: RetryPolicy::default(),
            wait: Duration::from_secs(15),
        },
        load_wait: Duration::from_secs(60),
        sweep,
    }
}

/// The bounds of the groups in the topic `declared`, with records of at most
/// `record_bytes`.
fn limits(declared: &Declared, record_bytes: usize) -> Limits {
    Limits {
        retention_bytes: declared.max_bytes.unwrap_or_default(),
        record_bytes,
        ..Limits::default()
    }
}

/// How the gateway keeps transactions in the topic `declared`, and brings them
/// to their topics as `copying` says.
fn rules(declared: &Declared, copying: Producing) -> Rules {
    Rules {
        limits: ledger::Limits {
            ids: 65_536,
            idle: Duration::from_hours(24 * 7),
            retention_bytes: declared.max_bytes.unwrap_or_default(),
        },
        max_timeout: Duration::from_mins(15),
        wait: Duration::from_secs(5),
        keeping: keeping(&copying.writer, Duration::from_secs(1)),
        copying,
    }
}

/// A gateway connected to its brokers, ready to serve Kafka clients.
#[derive(Debug)]
pub struct Gateway {
    links: BrokerLinks,
    view: View,
    /// How each worker appends.
    producing: Producing,
    /// Without a groups topic, none.
    groups: Option<Declared>,
    /// Without a transactions topic, none.
    transactions: Option<Declared>,
    local: NodeId,
    /// The admin endpoint of the gateway's broker, if it has one.
    admin: Option<Address>,
    /// The certificate's files, if users sign in.
    users: Option<Files>,
    workers: NonZeroUsize,
    // Dropped last: the SDK owner threads behind the links.
    runtime: WriterRuntime,
}

/// The partitions of `topic`, one of the gateway's own.
fn own(topic: Option<Declared>) -> usize {
    topic.map_or(0, |topic| topic.partitions as usize)
}

/// How many writers one partition may have, and how many readers there are, with
/// this many `workers`. Each of those writes to a partition as a producer of its
/// own.
fn clients(settings: &Settings, workers: usize) -> (usize, usize) {
    let (groups, staged) = (own(settings.groups), own(settings.transactions));
    let (writers, kept) = match staged {
        0 => (workers, groups),
        // It may read each partition that it brings something to first.
        _ => (workers + TRANSACTIONAL, groups + staged + COPIES),
    };
    // Twice as many leaves room for those still closing.
    (writers, 2 * (READERS + kept))
}

impl Gateway {
    /// Connect to the brokers of `settings`, for `workers` connection
    /// workers. The gateway stores its APPENDs with `compression`,
    /// whatever codec Kafka producers use.
    ///
    /// # Errors
    ///
    /// Fails when the settings give no valid bounds, the SDK runtime does
    /// not start, or the links do not connect.
    pub async fn connect(
        settings: &Settings,
        compression: Compression,
        workers: NonZeroUsize,
    ) -> Result<Self, Box<dyn Error>> {
        let count = workers.get();
        // Kafka producers batch already: APPENDs up to the packet size, not
        // the SDK's 64 KiB, nearly double what four in flight per
        // partition carry for 1 KiB records. A Kafka record takes three of
        // an APPEND's parts, so small records fill one far below that:
        // sixteen in flight carry 10-17% more 128-byte records.
        let batching = Batching {
            compression,
            target_bytes: Some(PACKET_BYTES),
            inflight_appends: Some(16),
            pending_bytes: Some(PENDING_BYTES / count),
        };
        let partitions = settings.partitions.max(1);
        let (writers, readers) = clients(settings, count);
        // Subscriptions are partitions times consumers.
        let consumers = readers.div_ceil(partitions);
        let config = Config::new(
            settings.target.clone(),
            [PACKET_BYTES, PACKET_BYTES, RECORDS, PARTS, RECORDS, PARTS],
            [partitions, writers, consumers, READER_QUEUE],
            Duration::from_secs(5),
            batching,
        )?;
        let view = settings.view();
        if let Some(address) = &settings.admin {
            address.endpoint.parse::<Endpoint>()?;
        }
        let runtime = config.codec(WriterRuntime::new()?);
        let links = BrokerLinks::connect(&runtime, config.links).await?;
        Brokers::new(
            links.clone(),
            &view.gateways,
            view.local,
            view.cluster.clone(),
        )?;
        // The rest of a worker's room for writers is for the groups topic.
        let kept = own(settings.groups);
        let producing = Producing {
            writer: config.writer,
            retry: RetryPolicy::default(),
            partitions: partitions - kept.min(partitions - 1),
            wait: Duration::from_secs(30),
            batch_bytes: BATCH_BYTES,
            batch_records: BATCH_RECORDS,
            decoded_bytes: DECODED_BYTES / workers,
        };
        Ok(Self {
            links,
            view,
            producing,
            groups: settings.groups,
            transactions: settings.transactions,
            local: settings.node,
            admin: settings.admin.clone(),
            users: settings.users.clone(),
            workers,
            runtime,
        })
    }

    /// Whether the gateway serves consumer groups: only with a groups
    /// topic.
    pub const fn grouped(&self) -> bool {
        self.groups.is_some()
    }

    /// Serve the Kafka clients `listener` accepts, and keep the groups, on
    /// threads of the gateway's own. Dropping the future stops them and
    /// waits until they end, which closes every connection.
    ///
    /// # Errors
    ///
    /// As [`server::accept`], or when a thread does not start or fails.
    pub async fn serve(&self, listener: TcpListener) -> io::Result<Infallible> {
        let (count, limits) = (self.workers.get(), self.limits());
        let outstanding = limits.connections * limits.pipelined;
        let entrance = self.entrance().await?;
        let mut threads = Threads::default();
        let groups = match &self.groups {
            Some(declared) => {
                let bounds = Bounds {
                    request_topics: limits.request_topics,
                    request_partitions: limits.request_partitions,
                    answering: outstanding * count,
                    per_worker: outstanding,
                    leader_wait: self.view.leader_wait,
                };
                let users = entrance.directory();
                Some(self.keep(&mut threads, declared, users, bounds).await?)
            }
            None => None,
        };
        let mut workers = Vec::with_capacity(count);
        for index in 0..count {
            let asking = match &groups {
                Some(endpoint) => {
                    let connected = Asking::connect(self.context(), endpoint.clone(), outstanding);
                    Some(connected.await.map_err(io::Error::other)?)
                }
                None => None,
            };
            let admin = self.admin().await?;
            let (hand, handed) = mpsc::channel(1);
            let (links, view) = (self.links.clone(), self.view.clone());
            let producing = self.producing.clone();
            let readers = READERS.div_ceil(count);
            let door = entrance.door();
            threads.spawn(&format!("kafka/worker-{index}"), move || async move {
                let cluster = Cluster::new(links, view, admin, producing, readers);
                let cluster = cluster.map_err(|failure| failure.to_string())?;
                let incoming = server::Incoming::Handed(handed);
                let served = server::serve(incoming, &cluster, asking.as_ref(), &door, limits);
                served.await.map_err(|failure| failure.to_string())
            })?;
            workers.push(hand);
        }
        tokio::select! {
            accepted = server::accept(&listener, &workers) => accepted,
            ended = threads.ended() => Err(io::Error::other(ended)),
            never = entrance.follow() => match never {},
        }
    }

    /// Lets everybody in, unless users sign in.
    async fn entrance(&self) -> io::Result<Entrance> {
        let Some(files) = &self.users else {
            return Ok(Entrance::trusted());
        };
        let keys = self.admin.as_ref().and_then(|admin| admin.keys.as_ref());
        match (keys, self.admin().await?) {
            (Some((key, _)), Some(admin)) => Entrance::users(files.clone(), admin, key),
            // Never let everybody in instead.
            _ => Err(io::Error::other(
                "users sign in only with a gateway key and the broker's admin endpoint",
            )),
        }
    }

    /// Start the owner of the groups in topic `declared`, and of the
    /// transactions, on a thread, for `users`. Gives where workers connect.
    async fn keep(
        &self,
        threads: &mut Threads,
        declared: &Declared,
        users: Option<Directory>,
        bounds: Bounds,
    ) -> io::Result<Endpoint> {
        let bound = Bound::new(self.context(), bounds)
            .await
            .map_err(io::Error::other)?;
        let endpoint = bound.endpoint.clone();
        let (links, view, local) = (self.links.clone(), self.view.clone(), self.local);
        let writer = &self.producing.writer;
        let limits = limits(declared, writer.limits.max_record_bytes);
        let keeping = keeping(writer, Duration::from_secs(60));
        let rules = (self.transactions).map(|declared| rules(&declared, self.producing.clone()));
        threads.spawn("kafka/groups", move || async move {
            let brokers = Brokers::new(links.clone(), &view.gateways, view.local, view.cluster);
            let brokers = brokers.map_err(|failure| failure.to_string())?;
            let groups = Groups::new(links.clone(), local, limits, keeping);
            let transactions = rules.map(|rules| Transactions::new(links, local, rules));
            let kept = (&groups, transactions.as_ref());
            match Answering::new(kept, &brokers, users, bound, bounds)
                .serve()
                .await {}
        })?;
        Ok(endpoint)
    }

    /// Each worker's bounds.
    fn limits(&self) -> server::Limits {
        let (count, all) = (self.workers.get(), server::Limits::default());
        server::Limits {
            connections: all.connections.div_ceil(count),
            signing: Signing {
                clients: all.signing.clients.div_ceil(count),
                per_address: all.signing.per_address.div_ceil(count),
            },
            buffered_bytes: all.buffered_bytes / count,
            ..all
        }
    }

    /// A client of the broker's admin endpoint, if it has one.
    async fn admin(&self) -> io::Result<Option<Admin>> {
        let Some(address) = &self.admin else {
            return Ok(None);
        };
        let admin = Admin::connect(self.context(), address.clone()).await;
        admin.map(Some).map_err(io::Error::other)
    }

    fn context(&self) -> &ozzy::Context {
        self.runtime.context()
    }

    /// Close the links to the brokers.
    ///
    /// # Errors
    ///
    /// Fails when a link does not close cleanly.
    pub async fn shutdown(self) -> Result<(), BrokerLinkError> {
        self.links.shutdown().await
    }
}
