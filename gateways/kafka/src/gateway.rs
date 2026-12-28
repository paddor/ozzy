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
use crate::groups::answering::{Answering, Bound, Bounds};
use crate::groups::{Groups, Keeping, asking::Asking, topic::Declared};
use crate::server::signin::Signing;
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

/// How the gateway keeps the groups of the groups topic `declared`,
/// writing them as `writer` says.
fn keeping(declared: &Declared, writer: &SharedTopicWriterConfig) -> Keeping {
    Keeping {
        limits: Limits {
            retention_bytes: declared.max_bytes.unwrap_or_default(),
            record_bytes: writer.limits.max_record_bytes,
            ..Limits::default()
        },
        writer: writer.clone(),
        retry: RetryPolicy::default(),
        load_wait: Duration::from_secs(60),
        store_wait: Duration::from_secs(15),
        sweep: Duration::from_secs(60),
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
    keeping: Option<Keeping>,
    local: NodeId,
    /// The admin endpoint of the gateway's broker, if it has one.
    admin: Option<Address>,
    /// The certificate's files, if users sign in.
    users: Option<Files>,
    workers: NonZeroUsize,
    // Dropped last: the SDK owner threads behind the links.
    runtime: WriterRuntime,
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
        // Subscriptions are partitions times consumers. Twice the readers
        // leaves room for those still closing. Each worker writes to a
        // partition as a producer of its own.
        let partitions = settings.partitions.max(1);
        let consumers = (2 * READERS).div_ceil(partitions);
        let config = Config::new(
            settings.target.clone(),
            [PACKET_BYTES, PACKET_BYTES, RECORDS, PARTS, RECORDS, PARTS],
            [partitions, count, consumers, READER_QUEUE],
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
        let keeping = (settings.groups).map(|declared| keeping(&declared, &config.writer));
        // The rest of a worker's room for writers is for the groups topic.
        let kept = (settings.groups.as_ref()).map_or(0, |topic| topic.partitions as usize);
        let producing = Producing {
            writer: config.writer,
            retry: RetryPolicy::default(),
            partitions: partitions - kept.min(partitions - 1),
            wait: Duration::from_secs(30),
            batch_bytes: BATCH_BYTES,
            batch_records: BATCH_RECORDS,
            decoded_bytes: DECODED_BYTES / count,
        };
        Ok(Self {
            links,
            view,
            producing,
            keeping,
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
        self.keeping.is_some()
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
        let groups = match &self.keeping {
            Some(keeping) => {
                let bounds = Bounds {
                    request_topics: limits.request_topics,
                    request_partitions: limits.request_partitions,
                    answering: outstanding * count,
                    per_worker: outstanding,
                    leader_wait: self.view.leader_wait,
                };
                let users = entrance.directory();
                Some(
                    self.keep(&mut threads, keeping.clone(), users, bounds)
                        .await?,
                )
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

    /// Start the owner of the groups on a thread, kept as `keeping` says, for
    /// `users`. Gives where workers connect.
    async fn keep(
        &self,
        threads: &mut Threads,
        keeping: Keeping,
        users: Option<Directory>,
        bounds: Bounds,
    ) -> io::Result<Endpoint> {
        let bound = Bound::new(self.context(), bounds)
            .await
            .map_err(io::Error::other)?;
        let endpoint = bound.endpoint.clone();
        let (links, view, local) = (self.links.clone(), self.view.clone(), self.local);
        threads.spawn("kafka/groups", move || async move {
            let brokers = Brokers::new(links.clone(), &view.gateways, view.local, view.cluster);
            let brokers = brokers.map_err(|failure| failure.to_string())?;
            let groups = Groups::new(links, local, keeping);
            match Answering::new(&groups, &brokers, users, bound, bounds)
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
