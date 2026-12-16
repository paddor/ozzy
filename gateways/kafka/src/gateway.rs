//! One gateway beside one broker: its bounds, and its links and state
//! assembled from [`Settings`].

use crate::admin::Admin;
use crate::coordinator::Limits;
use crate::groups::{Groups, Keeping};
use crate::{Settings, cluster::Cluster, server, writers::Producing};
use ozzy::{
    BrokerLinkError, BrokerLinks, RetryPolicy, WriterRuntime,
    client::{Batching, Compression, Config},
};
use std::{convert::Infallible, error::Error, io, time::Duration};
use tokio::net::TcpListener;

/// Largest APPEND packet and record the gateway's links carry.
const PACKET_BYTES: usize = 1024 * 1024;

/// Records one APPEND or one delivery carries.
const RECORDS: usize = 1024;

/// Parts one APPEND or one delivery carries: a Kafka record is kept as
/// three, so fewer would cut every packet short.
const PARTS: usize = 3 * RECORDS;

/// Unconfirmed bytes one topic's writer holds before its producers wait.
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

/// A gateway connected to its brokers, ready to serve Kafka clients.
#[derive(Debug)]
pub struct Gateway {
    cluster: Cluster,
    /// Without a groups topic, none.
    groups: Option<Groups>,
    links: BrokerLinks,
    // Dropped last: the SDK owner threads behind the links.
    _runtime: WriterRuntime,
}

impl Gateway {
    /// Connect to the brokers of `settings`. The gateway stores its
    /// APPENDs with `compression`, whatever codec Kafka producers use.
    ///
    /// # Errors
    ///
    /// Fails when the settings give no valid bounds, the SDK runtime does
    /// not start, or the links do not connect.
    pub async fn connect(
        settings: &Settings,
        compression: Compression,
    ) -> Result<Self, Box<dyn Error>> {
        // Kafka producers batch already: APPENDs up to the packet size, not
        // the SDK's 64 KiB, nearly double what four in flight per
        // partition carry for 1 KiB records. A Kafka record takes three of
        // an APPEND's parts, so small records fill one far below that:
        // sixteen in flight carry 10-17% more 128-byte records.
        let batching = Batching {
            compression,
            target_bytes: Some(PACKET_BYTES),
            inflight_appends: Some(16),
            pending_bytes: Some(PENDING_BYTES),
        };
        // Subscriptions are partitions times consumers. Twice the readers
        // leaves room for those still closing.
        let partitions = settings.partitions.max(1);
        let consumers = (2 * READERS).div_ceil(partitions);
        let config = Config::new(
            settings.brokers.clone(),
            [PACKET_BYTES, PACKET_BYTES, RECORDS, PARTS, RECORDS, PARTS],
            [partitions, 1, consumers, READER_QUEUE],
            Duration::from_secs(5),
            batching,
        )?;
        let runtime = config.codec(WriterRuntime::new()?);
        let links = BrokerLinks::connect(&runtime, config.links).await?;
        let groups = settings.groups.map(|declared| {
            let limits = Limits {
                retention_bytes: declared.max_bytes.unwrap_or_default(),
                record_bytes: config.writer.limits.max_record_bytes,
                ..Limits::default()
            };
            let keeping = Keeping {
                limits,
                writer: config.writer.clone(),
                retry: RetryPolicy::default(),
                load_wait: Duration::from_secs(60),
                store_wait: Duration::from_secs(15),
                sweep: Duration::from_secs(60),
            };
            Groups::new(links.clone(), settings.node, keeping)
        });
        let producing = Producing {
            writer: config.writer,
            retry: RetryPolicy::default(),
            topics: 1024,
            wait: Duration::from_secs(30),
            batch_bytes: BATCH_BYTES,
            batch_records: BATCH_RECORDS,
            decoded_bytes: DECODED_BYTES,
        };
        let admin = match &settings.admin {
            Some(endpoint) => Some(Admin::connect(runtime.context(), endpoint).await?),
            None => None,
        };
        let cluster = Cluster::new(links.clone(), settings.view(), admin, producing, READERS)?;
        Ok(Self {
            cluster,
            groups,
            links,
            _runtime: runtime,
        })
    }

    /// Whether the gateway serves consumer groups: only with a groups
    /// topic.
    pub const fn grouped(&self) -> bool {
        self.groups.is_some()
    }

    /// Serve the Kafka clients `listener` accepts, and keep the groups.
    ///
    /// # Errors
    ///
    /// As [`server::serve`].
    pub async fn serve(&self, listener: TcpListener) -> io::Result<Infallible> {
        let limits = server::Limits::default();
        let serving = server::serve(listener, &self.cluster, self.groups.as_ref(), limits);
        let Some(groups) = &self.groups else {
            return serving.await;
        };
        tokio::select! {
            served = serving => served,
            never = groups.run() => match never {},
        }
    }

    /// Close the links to the brokers.
    ///
    /// # Errors
    ///
    /// Fails when a link does not close cleanly.
    pub async fn shutdown(self) -> Result<(), BrokerLinkError> {
        drop(self.groups);
        drop(self.cluster);
        self.links.shutdown().await
    }
}
