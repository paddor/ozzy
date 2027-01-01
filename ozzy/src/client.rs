//! Checked configuration of one client: link reservations for its
//! producers and consumers, and producer batching. Language bindings,
//! gateways, and connectors size their sessions here.

use crate::{
    AppendLinkLimits, BrokerAddress, BrokerLinksConfig, DataLimits, EnvelopeLimits, NodeId,
    ReaderLinkLimits, SdkClock, SecretKey, SharedTopicWriterConfig, WriterRuntime, handshake,
};
use ozzy_runtime::replicated::TopicRoutes;
use std::{num::NonZeroUsize, time::Duration};

/// Whole-APPEND payload codec for every partition writer of a client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    /// Uncompressed APPEND payloads.
    Raw,
    /// LZ4 when that is smaller.
    Lz4,
    /// Zstd at the SDK's fixed level when that is smaller. Experimental.
    Zstd,
}

/// Producer packing for every partition writer of a client.
#[derive(Clone, Copy, Debug)]
pub struct Batching {
    /// Whole-APPEND payload codec.
    pub compression: Compression,
    /// Uncompressed APPEND target bytes; `None` keeps the SDK default of 64
    /// KiB, or the largest payload if that is less.
    pub target_bytes: Option<usize>,
    /// APPENDs awaiting confirmation per partition, 1 to 64; `None` keeps four.
    pub inflight_appends: Option<usize>,
    /// Admitted, unconfirmed bytes per producer across its partitions;
    /// `None` bounds each partition only.
    pub pending_bytes: Option<usize>,
}
impl Batching {
    fn writer(self, limits: DataLimits) -> SharedTopicWriterConfig {
        let mut writer = SharedTopicWriterConfig::new(limits);
        writer.compress_payloads = self.compression != Compression::Raw;
        if let Some(bytes) = self.target_bytes {
            writer.batch_target_bytes = bytes;
        }
        if let Some(requests) = self.inflight_appends {
            writer.inflight_appends = requests;
        }
        writer.pending_bytes = self.pending_bytes;
        writer
    }
}

/// The brokers a client connects to, and what it proves itself with. A list
/// of brokers converts into a target without a key.
#[derive(Clone, Debug)]
pub struct Target {
    /// One or three brokers.
    pub brokers: Vec<BrokerAddress>,
    /// The client's key. Brokers with a public key need it.
    pub key: Option<SecretKey>,
}

impl From<Vec<BrokerAddress>> for Target {
    fn from(brokers: Vec<BrokerAddress>) -> Self {
        Self { brokers, key: None }
    }
}

/// Checked reservations of one client: its links to every broker and its
/// producers' batching.
///
/// Using it takes three steps, of which the first two are easy to miss: start
/// the runtime with `WriterRuntime::with_owners(config.owner_threads)`, give
/// it the codec with [`Self::codec`], then pass it with `links` to
/// [`BrokerLinks::connect`](crate::BrokerLinks::connect). Topic writers take
/// a clone of `writer`.
#[derive(Debug, Clone)]
pub struct Config {
    /// Shared session and transport reservations.
    pub links: BrokerLinksConfig,
    /// Per-producer batching and admission configuration. `links` has room for
    /// it as it is here: changing a limit afterwards may leave too little.
    pub writer: SharedTopicWriterConfig,
    /// Payload codec. Of these, [`Compression::Zstd`] takes effect only through
    /// [`Self::codec`].
    pub compression: Compression,
    /// SDK owner threads. Partition writers take them in turn, each with its
    /// own writer links; reads and control stay on the first. Takes effect only
    /// when the runtime is started with as many.
    pub owner_threads: NonZeroUsize,
}
impl Config {
    /// Validate finite bounds and reserve all configured client roles.
    ///
    /// `bounds`, each for one request or delivery except the second:
    ///
    /// 1. most payload bytes
    /// 2. most payload bytes of one record
    /// 3. most records a producer puts into one
    /// 4. most payload parts a producer puts into one
    /// 5. most records a consumer takes in one
    /// 6. most payload parts a consumer takes in one
    ///
    /// `capacity`, each at least 1:
    ///
    /// 1. partitions in use at a time, over all topics
    /// 2. producers open at a time on each of them, every one a
    ///    [`SharedTopicWriter`](crate::SharedTopicWriter) of its own, as
    ///    `writer` does not let them be cloned
    /// 3. consumers open at a time on each of them
    /// 4. received frames that wait per partition and consumer, at most 64
    ///
    /// `timeout` bounds each control request, such as a topic lookup, and not
    /// the wait for a confirmation or a record.
    ///
    /// One SDK owner thread; see [`Self::with_owner_threads`]. The client gets
    /// a fresh node ID, so connect only one client with each configuration.
    pub fn new(
        target: impl Into<Target>,
        bounds: [usize; 6],
        capacity: [usize; 4],
        timeout: Duration,
        batching: Batching,
    ) -> Result<Self, String> {
        let Target { brokers, key } = target.into();
        let [packet, record, records, parts, reader_records, reader_parts] = bounds;
        let limits = DataLimits {
            envelope: EnvelopeLimits {
                max_metadata_bytes: 65536,
                max_payload_bytes: packet,
            },
            max_record_bytes: record,
            max_records: records,
            max_parts: parts,
        };
        let writer = batching.writer(limits);
        let compression = batching.compression;
        let receive = DataLimits {
            max_records: reader_records,
            max_parts: reader_parts,
            ..limits
        };
        let [partitions, producers, consumers, reader_queue_messages] = capacity;
        let mut reader = ReaderLinkLimits {
            // Room for every consumer to read every partition, capped at the
            // link maximum: with a topic each, consumers need far less.
            subscriptions: partitions
                .checked_mul(consumers)
                .ok_or_else(invalid)?
                .min(ReaderLinkLimits::MAX_SUBSCRIPTIONS),
            bytes: 0,
            queue_messages: reader_queue_messages,
        };
        reader.bytes = reader
            .reservation_bytes(receive, brokers.len())
            .ok_or_else(invalid)?;
        let append = append_limits(&writer, partitions, producers)?;
        let mut parameters =
            handshake::Parameters::streaming(receive, handshake::PRODUCER | handshake::CONSUMER)
                .map_err(|e| e.to_string())?;
        // Group consumers need progress and membership; brokers offer both.
        let groups = handshake::OWNER_PROGRESS | handshake::OWNER_GROUPS;
        parameters.capabilities |= handshake::OWNER_ROUTING | handshake::OWNER_READ | groups;
        parameters.required_capabilities |= groups;
        let mut links = BrokerLinksConfig {
            local: (key.as_ref()).map_or_else(NodeId::new, |key| key.public().fresh_node_id()),
            brokers,
            key,
            parameters,
            requests: 64,
            control_bytes: 0,
            routing_bytes: routing_bytes(partitions)?,
            append: Some(append),
            reader: Some(reader),
            maximum_partitions: partitions,
            request_timeout: timeout,
            retry_interval: timeout.min(Duration::from_millis(50)),
            clock: SdkClock::default(),
        };
        links.control_bytes = links.control_reservation_bytes().ok_or_else(invalid)?;
        links.validate().map_err(|e| e.to_string())?;
        Ok(Self {
            links,
            writer,
            compression,
            owner_threads: NonZeroUsize::MIN,
        })
    }

    /// Allow topics with `partitions` partitions in all, for a client that writes
    /// or reads only some of them. The capacity given to [`Self::new`] is what it
    /// has room to use at a time.
    pub fn with_partitions_of_topics(mut self, partitions: usize) -> Result<Self, String> {
        self.links.maximum_partitions = partitions;
        self.links.routing_bytes = routing_bytes(partitions)?;
        self.links.validate().map_err(|error| error.to_string())?;
        Ok(self)
    }

    /// Use `threads` SDK owner threads, 1 to [`Self::MAX_OWNER_THREADS`]. Start
    /// the runtime with [`Self::owner_threads`] of them.
    pub fn with_owner_threads(mut self, threads: usize) -> Result<Self, String> {
        self.owner_threads = NonZeroUsize::new(threads)
            .filter(|threads| threads.get() <= Self::MAX_OWNER_THREADS)
            .ok_or("owner threads must be 1 to 64")?;
        Ok(self)
    }

    /// Select this client's codec on its new writer runtime. Connect the links
    /// with the handle this returns: they take the codec from it.
    pub fn codec(&self, runtime: WriterRuntime) -> WriterRuntime {
        match self.compression {
            Compression::Zstd => runtime.with_zstd(),
            Compression::Raw | Compression::Lz4 => runtime,
        }
    }

    /// Most SDK owner threads one client may start.
    pub const MAX_OWNER_THREADS: usize = 64;
}
fn invalid() -> String {
    "client limits need one or three brokers, at least one partition, producer, \
     and consumer, a reader queue of 1 to 64, and record and packet sizes that fit"
        .into()
}

/// Room for the routes of every partition, each in a topic of its own.
fn routing_bytes(partitions: usize) -> Result<usize, String> {
    TopicRoutes::reservation_bytes(1)
        .and_then(|bytes| bytes.checked_mul(partitions))
        .ok_or_else(invalid)
}

fn append_limits(
    writer: &SharedTopicWriterConfig,
    partitions: usize,
    producers: usize,
) -> Result<AppendLinkLimits, String> {
    let reservation = writer.link_reservation(65536).ok_or_else(invalid)?;
    let writers = partitions.checked_mul(producers).ok_or_else(invalid)?;
    // Every writer's full window plus one opening request, capped at the
    // link maximums. Past them, sends wait for room instead of failing.
    let requests = writers
        .checked_mul(writer.inflight_appends)
        .and_then(|requests| requests.checked_add(1))
        .ok_or_else(invalid)?
        .min(AppendLinkLimits::MAX_REQUESTS);
    let writers = writers.min(AppendLinkLimits::MAX_WRITERS);
    Ok(AppendLinkLimits {
        writers,
        requests,
        records: requests
            .checked_mul(writer.limits.max_records)
            .ok_or_else(invalid)?
            .min(AppendLinkLimits::MAX_RECORDS),
        bytes: writers
            .checked_mul(reservation.idle_bytes)
            .and_then(|idle| {
                requests
                    .checked_mul(reservation.request_bytes)?
                    .checked_add(idle)
            })
            .ok_or_else(invalid)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(capacity: [usize; 4], batching: Batching) -> Result<Config, String> {
        let broker = BrokerAddress {
            node: NodeId::from_bytes([1; 16]),
            endpoint: "inproc://peer".parse().map_err(|e| format!("{e:?}"))?,
            data_endpoint: "inproc://data".parse().map_err(|e| format!("{e:?}"))?,
            reader_endpoint: None,
            public_key: None,
        };
        let bounds = [1_048_576, 65536, 2048, 2048, 2048, 2048];
        Config::new(
            vec![broker],
            bounds,
            capacity,
            Duration::from_secs(5),
            batching,
        )
    }

    #[test]
    fn batching_sizes_writers_and_link_windows() -> Result<(), String> {
        let unset = Batching {
            compression: Compression::Lz4,
            target_bytes: None,
            inflight_appends: None,
            pending_bytes: None,
        };
        let defaults = config([4, 2, 1, 32], unset)?;
        assert_eq!(defaults.writer.batch_target_bytes, 65536);
        assert_eq!(defaults.writer.inflight_appends, 4);
        assert_eq!(defaults.links.append.map(|a| a.requests), Some(33));

        let pipelined = Batching {
            compression: Compression::Raw,
            target_bytes: Some(1_048_576),
            inflight_appends: Some(5),
            pending_bytes: None,
        };
        let config = config([4, 2, 1, 32], pipelined)?;
        assert!(!config.writer.compress_payloads);
        assert_eq!(config.writer.batch_target_bytes, 1_048_576);
        assert_eq!(config.writer.inflight_appends, 5);
        let append = config.links.append.ok_or("no append limits")?;
        assert_eq!((append.writers, append.requests), (8, 41));
        assert_eq!(append.records, 41 * 2048);
        Ok(())
    }

    /// How many partitions a client may use is what it asked for, whether
    /// they are of one topic or of many.
    #[test]
    fn a_client_has_routing_room_for_all_its_partitions() -> Result<(), String> {
        let batching = Batching {
            compression: Compression::Lz4,
            target_bytes: None,
            inflight_appends: None,
            pending_bytes: None,
        };
        for partitions in [1, 1_024, 10_000] {
            let links = config([partitions, 1, 1, 32], batching)?.links;
            assert_eq!(links.maximum_partitions, partitions);
            for topics in [1, partitions] {
                let topic = TopicRoutes::reservation_bytes(partitions / topics);
                let needed = topic.and_then(|bytes| bytes.checked_mul(topics));
                assert!(needed.is_some_and(|bytes| bytes <= links.routing_bytes));
            }
        }
        Ok(())
    }

    #[test]
    fn large_windows_share_the_link_maximums() -> Result<(), String> {
        let pipelined = Batching {
            compression: Compression::Lz4,
            target_bytes: Some(1_048_576),
            inflight_appends: Some(5),
            pending_bytes: None,
        };
        // 288 partitions x 4 producers: 5761 full windows exceed the records.
        let config = config([288, 4, 4, 32], pipelined)?;
        let append = config.links.append.ok_or("no append limits")?;
        assert_eq!(append.requests, 5761);
        assert_eq!(append.records, AppendLinkLimits::MAX_RECORDS);
        Ok(())
    }

    #[test]
    fn owner_threads_default_to_one_and_stay_bounded() -> Result<(), String> {
        let batching = Batching {
            compression: Compression::Lz4,
            target_bytes: None,
            inflight_appends: None,
            pending_bytes: None,
        };
        let config = config([4, 2, 1, 32], batching)?;
        assert_eq!(config.owner_threads.get(), 1);
        assert_eq!(config.clone().with_owner_threads(4)?.owner_threads.get(), 4);
        assert!(config.clone().with_owner_threads(0).is_err());
        assert!(
            config
                .with_owner_threads(Config::MAX_OWNER_THREADS + 1)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn a_topic_each_for_many_consumers_and_producers_fits() -> Result<(), String> {
        let batching = Batching {
            compression: Compression::Lz4,
            target_bytes: None,
            inflight_appends: None,
            pending_bytes: None,
        };
        let many = config([500, 500, 500, 32], batching)?.links;
        assert_eq!(many.reader.map(|it| it.subscriptions), Some(65_536));
        assert_eq!(many.append.map(|it| it.writers), Some(65_536));
        for none in [[0, 1, 1, 32], [1, 0, 1, 32], [1, 1, 0, 32], [1, 1, 1, 0]] {
            assert!(config(none, batching).is_err(), "{none:?}");
        }
        Ok(())
    }
}
