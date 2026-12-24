//! Actual shared SDK with an independent record/offset oracle across process death.

use bytes::Bytes;
use ozzy_broker::CheckedConfig;
use ozzy_proto::{
    EnvelopeLimits, MessageId, NodeId, Offset, ProducerId,
    append::{AppendDisposition, Policy},
    data::DataLimits,
    handshake,
};
use ozzy_runtime::replicated::{
    AppendLinkLimits, BrokerLinks, BrokerLinksConfig, ReaderLinkLimits, RecordInput, RetryPolicy,
    SdkClock, SharedTopicPendingRecord, SharedTopicWriter, SharedTopicWriterConfig,
    TopicCheckpoint, TopicReader, TopicReaderConfig, TopicRoutes, WriterRuntime,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

mod consumers;
mod progress;
mod workload;
pub use progress::{ProgressTimeout, progress_timeout};
pub use workload::SizeMix;

/// Production SDK client with an independent bounded record and offset oracle.
pub struct Client {
    /// Shared authenticated SDK links for controlled disconnect and reconnect schedules.
    pub links: BrokerLinks,
    runtime: WriterRuntime,
    writer: SharedTopicWriter,
    /// The writer topic's routes on `links`, registered at open.
    routes: TopicRoutes,
    links_config: BrokerLinksConfig,
    keys: Vec<[u8; 4]>,
    history: Vec<Vec<(MessageId, Vec<Bytes>)>>,
    bases: Vec<usize>,
    next_sequences: Vec<u64>,
    submitted: Vec<Submitted>,
    policy: Policy,
    verified: Arc<AtomicU64>,
    writer_config: SharedTopicWriterConfig,
    /// One retention-gap check writes at most this many 64 KiB chunks.
    retention_chunks: usize,
    /// Second producer repeating every paced record, for topic deduplication.
    redundant: Option<Box<SharedTopicWriter>>,
    repeated: Vec<(MessageId, SharedTopicPendingRecord)>,
    stored: u64,
    duplicates: u64,
}

/// Admitted observation paired with independently retained record evidence.
#[derive(Debug)]
pub struct Pending {
    /// Independent confirmation observation; dropping its future cannot retract admission.
    pub record: SharedTopicPendingRecord,
    producer: ProducerId,
    id: MessageId,
    /// Independently submitted payload parts for later consumer comparison.
    pub parts: Vec<Bytes>,
}

struct Submitted {
    producer: ProducerId,
    partition: u32,
    sequence: u64,
    id: MessageId,
    parts: Vec<Bytes>,
}

impl Client {
    /// Open producer and consumer access on a new real SDK runtime.
    pub async fn open(checked: &CheckedConfig) -> Self {
        let runtime = WriterRuntime::new().unwrap();
        Self::open_with_runtime(checked, &runtime).await
    }

    /// Open access using the same OMQ context as the memory brokers.
    pub async fn open_with_runtime(checked: &CheckedConfig, runtime: &WriterRuntime) -> Self {
        Self::open_with_clock(checked, runtime, SdkClock::default()).await
    }

    /// Share independently stepped protocol time with the memory brokers.
    pub async fn open_with_clock(
        checked: &CheckedConfig,
        runtime: &WriterRuntime,
        clock: SdkClock,
    ) -> Self {
        let writer_config = SharedTopicWriterConfig::new(DATA_LIMITS);
        Self::open_shaped(checked, runtime, clock, writer_config).await
    }

    /// Open with packets and windows sized for paced waves. A redundant
    /// client's second producer repeats every paced record.
    pub async fn open_paced(checked: &CheckedConfig, redundant: bool) -> Self {
        let runtime = WriterRuntime::new().unwrap();
        let mut writer_config = SharedTopicWriterConfig::new(PACED_LIMITS);
        writer_config.batch_target_bytes = 256 * 1024;
        writer_config.inflight_appends = 4;
        let mut client = Self::open_shaped(
            checked,
            &runtime,
            SdkClock::default(),
            writer_config.clone(),
        )
        .await;
        if redundant {
            let writer = SharedTopicWriter::open(
                &client.links,
                "orders",
                writer_config,
                RetryPolicy::default(),
            )
            .await
            .unwrap();
            client.redundant = Some(Box::new(writer));
        }
        client
    }

    async fn open_shaped(
        checked: &CheckedConfig,
        runtime: &WriterRuntime,
        clock: SdkClock,
        writer_config: SharedTopicWriterConfig,
    ) -> Self {
        let topic = &checked.deployment.deployment().topics["orders"];
        let partitions = topic.partitions as usize;
        let links_config = links_config(checked, partitions, clock, writer_config.limits);
        let links = BrokerLinks::connect(runtime, links_config.clone())
            .await
            .unwrap();
        let writer = SharedTopicWriter::open(
            &links,
            "orders",
            writer_config.clone(),
            RetryPolicy::default(),
        )
        .await
        .unwrap();
        let routes = links.routes(writer.metadata().clone()).await.unwrap();
        Self {
            links,
            runtime: runtime.clone(),
            links_config,
            keys: partition_keys(&writer, topic.partitions),
            writer,
            routes,
            history: vec![Vec::new(); partitions],
            bases: vec![0; partitions],
            next_sequences: vec![0; partitions],
            submitted: Vec::new(),
            policy: checked.identity.mode.policy(),
            verified: Arc::default(),
            writer_config,
            retention_chunks: usize::try_from(
                (topic.retention.max_bytes.unwrap_or(0) + 2 * topic.segment_bytes) / (64 * 1024),
            )
            .unwrap()
            .max(256),
            redundant: None,
            repeated: Vec::new(),
            stored: 0,
            duplicates: 0,
        }
    }

    /// Admit four distinct records per partition without waiting for confirmation.
    pub async fn queue(&mut self, wave: usize) -> Vec<Pending> {
        self.queue_selected(wave, None).await
    }

    /// Resume or take over the saved identity, preserving oracle history.
    pub async fn reopen_producer(mut self, takeover: bool) -> Self {
        let trace = std::env::var("OZZY_SOAK_TRACE").is_ok_and(|value| value == "1");
        if trace {
            println!("producer close started, takeover={takeover}");
        }
        let identity = self.writer.identity();
        let config = self.writer_config.clone();
        let writer = if takeover {
            let writer = SharedTopicWriter::takeover(
                &self.links,
                "orders",
                identity,
                config,
                RetryPolicy::default(),
            )
            .await
            .unwrap();
            self.assert_old_producer_fenced().await;
            drop(self.writer);
            writer
        } else {
            self.writer.close().await.unwrap();
            SharedTopicWriter::resume(
                &self.links,
                "orders",
                identity,
                config,
                RetryPolicy::default(),
            )
            .await
            .unwrap()
        };
        if trace {
            println!("producer attachment finished");
        }
        assert_eq!(writer.producer(), identity.producer);
        if takeover {
            self.next_sequences = vec![0; self.keys.len()];
        }
        Self { writer, ..self }
    }

    /// Replace the actual OMQ connections and resume the producer's saved identity.
    /// Callers must close readers and settle observations before replacing links.
    pub async fn reconnect(mut self, runtime: &WriterRuntime, fresh_node: bool) -> Self {
        let identity = self.writer.identity();
        self.writer.close().await.unwrap();
        self.links.shutdown().await.unwrap();
        if fresh_node {
            self.links_config.local = NodeId::from_bytes(*uuid::Uuid::now_v7().as_bytes());
        }
        self.links = BrokerLinks::connect(runtime, self.links_config.clone())
            .await
            .unwrap();
        self.runtime = runtime.clone();
        self.writer = SharedTopicWriter::resume(
            &self.links,
            "orders",
            identity,
            SharedTopicWriterConfig::new(self.links_config.parameters.receive),
            RetryPolicy::default(),
        )
        .await
        .unwrap();
        self.routes = self
            .links
            .routes(self.writer.metadata().clone())
            .await
            .unwrap();
        self
    }

    /// Follow an expansion to the three brokers of `checked`: connect to them
    /// and resume the producer's saved identity, preserving oracle history.
    /// Callers must close readers first.
    pub async fn expanded(mut self, checked: &CheckedConfig) -> Self {
        let mut config = links_config(
            checked,
            self.keys.len(),
            self.links_config.clock.clone(),
            self.writer_config.limits,
        );
        config.local = self.links_config.local;
        self.links_config = config;
        self.policy = checked.identity.mode.policy();
        // The old links fail closed once their broker serves as one of three.
        let identity = self.writer.identity();
        let _ = self.writer.close().await;
        let _ = self.links.shutdown().await;
        self.links = BrokerLinks::connect(&self.runtime, self.links_config.clone())
            .await
            .unwrap();
        self.writer = SharedTopicWriter::resume(
            &self.links,
            "orders",
            identity,
            self.writer_config.clone(),
            RetryPolicy::default(),
        )
        .await
        .unwrap();
        self.routes = self
            .links
            .routes(self.writer.metadata().clone())
            .await
            .unwrap();
        self
    }

    /// Admit a wave excluding one unavailable partition.
    pub async fn queue_except(&mut self, wave: usize, partition: usize) -> Vec<Pending> {
        self.queue_selected(wave, Some(partition)).await
    }

    async fn queue_selected(&mut self, wave: usize, excluded: Option<usize>) -> Vec<Pending> {
        let mut pending = Vec::new();
        for partition in 0..self.keys.len() {
            if excluded == Some(partition) {
                continue;
            }
            for record in 0..4 {
                let id = MessageId::from_bytes(
                    ((wave * 1000 + partition * 10 + record + 1) as u128).to_be_bytes(),
                );
                let body =
                    Bytes::from(format!("wave-{wave}-partition-{partition}-record-{record}"));
                pending.push(self.admit(partition, id, vec![body]).await);
            }
        }
        pending
    }

    /// Admit bounded random 1 KiB payloads to partition zero.
    pub async fn queue_large(&mut self, wave: u32, records: u32) -> Vec<Pending> {
        let mut pending = Vec::new();
        for record in 0..records {
            let value = (1_u128 << 96) | (u128::from(wave) << 32) | u128::from(record);
            let id = MessageId::from_bytes(value.to_be_bytes());
            let mut state = (u64::from(wave) << 32) | (u64::from(record) + 1);
            let mut body = [0; 1024];
            for block in body.as_chunks_mut::<8>().0 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                block.copy_from_slice(&state.to_be_bytes());
            }
            let body = Bytes::copy_from_slice(&body);
            pending.push(self.admit(0, id, vec![body]).await);
        }
        pending
    }

    /// Verify confirmation identity, policy and offset before retaining evidence.
    pub async fn confirm(&mut self, pending: Vec<Pending>) {
        let mut confirmed = Vec::with_capacity(pending.len());
        for pending in pending {
            let receipt = self.confirm_record(&pending.record).await;
            self.count_disposition(&receipt);
            assert_eq!(receipt.record.policy, self.policy);
            assert_eq!(receipt.topic, pending.record.topic());
            assert_eq!(receipt.partition, pending.record.partition());
            assert_eq!(receipt.record.message_id, pending.id);
            assert_eq!(receipt.record.key.producer_id, pending.producer);
            assert_eq!(receipt.record.key.first_sequence, pending.record.sequence());
            self.submitted.retain(|submitted| {
                submitted.producer != pending.producer
                    || submitted.partition != receipt.partition
                    || submitted.sequence != pending.record.sequence()
            });
            confirmed.push((receipt.partition, receipt.record.offset, pending));
        }
        // Independent producers can confirm in a different order from admission.
        // The broker assigns one dense offset order for their shared partition.
        confirmed.sort_unstable_by_key(|(partition, offset, _)| (*partition, *offset));
        for (partition, offset, pending) in confirmed {
            let history = &mut self.history[partition as usize];
            assert_eq!(
                offset,
                (self.bases[partition as usize] + history.len()) as u64
            );
            history.push((pending.id, pending.parts));
        }
    }

    /// Confirm a paced wave. Each repeat must report its twin's offset, and
    /// each identity must report exactly one stored occurrence.
    pub async fn confirm_paced(&mut self, pending: Vec<Pending>) {
        let records = pending.len() as u64;
        let stored = self.stored;
        self.confirm(pending).await;
        if self.redundant.is_none() {
            return;
        }
        for (id, record) in std::mem::take(&mut self.repeated) {
            let receipt = self.confirm_record(&record).await;
            self.count_disposition(&receipt);
            assert_eq!(receipt.record.message_id, id);
            let partition = receipt.partition as usize;
            let slot = receipt.record.offset as usize - self.bases[partition];
            assert_eq!(self.history[partition][slot].0, id);
        }
        assert_eq!(self.stored - stored, records);
    }

    fn count_disposition(&mut self, receipt: &ozzy_runtime::replicated::SharedTopicReceipt) {
        match receipt.record.disposition {
            AppendDisposition::Stored => self.stored += 1,
            AppendDisposition::Duplicate => self.duplicates += 1,
            _ => {}
        }
    }

    /// Stored and duplicate receipts observed so far.
    pub fn dispositions(&self) -> (u64, u64) {
        (self.stored, self.duplicates)
    }

    async fn confirm_record(
        &self,
        pending: &SharedTopicPendingRecord,
    ) -> ozzy_runtime::replicated::SharedTopicReceipt {
        let routes = &self.routes;
        let mut confirmation = std::pin::pin!(pending.confirmed());
        loop {
            tokio::select! {
                result = &mut confirmation => return result.unwrap(),
                () = tokio::time::sleep(Duration::from_secs(5)) => {
                    eprintln!(
                        "waiting for partition {} sequence {}: route={:?}, stats={:?}",
                        pending.partition(), pending.sequence(),
                        routes.route(pending.partition()),
                        self.writer.partition_stats(pending.partition()),
                    );
                }
            }
        }
    }

    /// Links for one consumer-group member, as a separate client of the
    /// same brokers.
    pub async fn group_links(&self) -> BrokerLinks {
        let mut config = self.links_config.clone();
        config.local = NodeId::from_bytes(*uuid::Uuid::now_v7().as_bytes());
        config.parameters = handshake::Parameters::group(DATA_LIMITS, handshake::CONSUMER).unwrap();
        config.parameters.capabilities |= handshake::OWNER_ROUTING;
        config.append = None;
        BrokerLinks::connect(&self.runtime, config).await.unwrap()
    }

    /// Open at the retained oracle base or its observed end.
    pub async fn reader(&self, at_end: bool) -> TopicReader {
        TopicReader::open(
            self.links.clone(),
            "orders",
            TopicReaderConfig {
                start: if at_end || self.bases.iter().any(|&base| base > 0) {
                    ozzy_runtime::replicated::ReaderStart::Checkpoint(TopicCheckpoint {
                        topic: self.writer.metadata().id(),
                        positions: self
                            .history
                            .iter()
                            .enumerate()
                            .map(|(n, history)| {
                                (
                                    n as u32,
                                    Offset::new(if at_end {
                                        self.bases[n] + history.len()
                                    } else {
                                        self.bases[n]
                                    } as u64),
                                )
                            })
                            .collect(),
                    })
                } else {
                    ozzy_runtime::replicated::ReaderStart::Earliest
                },
                ..TopicReaderConfig::default()
            },
        )
        .await
        .unwrap()
    }

    /// Exclusive independently confirmed offsets by partition.
    pub fn positions(&self) -> Vec<usize> {
        self.history
            .iter()
            .zip(&self.bases)
            .map(|(history, base)| base + history.len())
            .collect()
    }

    /// Observe current routing for a controlled broker fault. A view change
    /// under load can leave the route briefly without a leader.
    pub async fn leader(&self, partition: u32) -> NodeId {
        loop {
            let generation = self.routes.generation();
            let route = self.routes.route(partition).unwrap();
            if let Some(leader) = route.and_then(|route| route.leader) {
                return leader;
            }
            self.routes.refresh(partition).unwrap();
            self.routes.changed_after(generation).await.unwrap();
        }
    }

    /// Resolve the first retained offset through the real reader protocol.
    pub async fn retained_floor(&self) -> Offset {
        let mut reader = TopicReader::open(
            self.links.clone(),
            "orders",
            TopicReaderConfig {
                partitions: Some(vec![0]),
                start: ozzy_runtime::replicated::ReaderStart::Checkpoint(TopicCheckpoint {
                    topic: self.writer.metadata().id(),
                    positions: vec![(0, Offset::ZERO)],
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        // Offset zero reports a gap even when every record has retired; an
        // Earliest subscription would park forever at the empty retained end.
        let floor = match reader.next().await {
            Ok(record) => {
                assert_eq!(record.partition, 0);
                record.offset
            }
            Err(ozzy_runtime::replicated::TopicReaderError::RetentionGap {
                partition,
                earliest,
            }) => {
                assert_eq!(partition, 0);
                earliest
            }
            Err(error) => panic!("retained floor lookup: {error:?}"),
        };
        reader.close().await.unwrap();
        floor
    }

    /// Check every received offset, identity, payload part and checkpoint.
    pub async fn read(&self, reader: &mut TopicReader, mut positions: Vec<usize>) {
        let wanted = self
            .history
            .iter()
            .zip(&positions)
            .zip(&self.bases)
            .map(|((history, &next), &base)| base + history.len() - next)
            .sum::<usize>();
        for _ in 0..wanted {
            let record = reader.next().await.unwrap();
            self.verify_record(&record, &mut positions);
        }
        assert_eq!(positions, self.positions());
        for (number, next) in reader.checkpoint().positions {
            assert_eq!(next.get(), positions[number as usize] as u64);
        }
    }

    fn verify_record(
        &self,
        record: &ozzy_runtime::replicated::TopicRecord,
        positions: &mut [usize],
    ) {
        let partition = record.partition as usize;
        let next = positions[partition];
        assert_eq!(record.offset, Offset::new(next as u64));
        let (id, body) = &self.history[partition][next - self.bases[partition]];
        assert_eq!(&record.message_id, id);
        assert_eq!(record.payload.as_slice(), body.as_slice());
        positions[partition] += 1;
        self.verified.fetch_add(1, Ordering::Relaxed);
    }

    /// Independent delivery verification count, preserved across SDK churn.
    pub fn verified_progress(&self) -> Arc<AtomicU64> {
        self.verified.clone()
    }

    /// Close producer admission and join the real SDK links.
    pub async fn close(self) {
        if let Some(redundant) = self.redundant {
            redundant.close().await.unwrap();
        }
        self.writer.close().await.unwrap();
        self.links.shutdown().await.unwrap();
    }

    /// Verify retained oracle evidence through a fresh reader.
    pub async fn replay(&self) {
        let mut reader = self.reader(false).await;
        self.read(&mut reader, self.bases.clone()).await;
        reader.close().await.unwrap();
    }

    /// Release verified payload evidence while retaining absolute offsets.
    pub fn discard_verified(&mut self) {
        for (history, base) in self.history.iter_mut().zip(&mut self.bases) {
            *base += history.len();
            history.clear();
        }
    }

    /// Independently submitted and confirmed identities and opaque payload parts.
    /// Outstanding submissions do not constitute confirmation evidence.
    pub fn evidence(&self) -> serde_json::Value {
        let routes = &self.routes;
        let records = |id: &MessageId, parts: &[Bytes]| {
            serde_json::json!({
                "id": id.as_bytes(), "parts": parts.iter().map(Bytes::as_ref).collect::<Vec<_>>()
            })
        };
        serde_json::json!({
            "producer": format!("{:?}", self.writer.identity()),
            "bases": self.bases, "next_sequences": self.next_sequences,
            "sdk": (0..self.keys.len()).map(|partition| serde_json::json!({
                "partition": partition,
                "route": format!("{:?}", routes.route(partition as u32)),
                "stats": format!("{:?}", self.writer.partition_stats(partition as u32)),
            })).collect::<Vec<_>>(),
            "confirmed": self.history.iter().map(|history| history.iter()
                .map(|(id, parts)| records(id, parts)).collect::<Vec<_>>()).collect::<Vec<_>>(),
            "submitted": self.submitted.iter().map(|submitted|
                serde_json::json!({"producer":submitted.producer.as_bytes(),
                    "partition":submitted.partition,"sequence":submitted.sequence,
                    "record":records(&submitted.id, &submitted.parts)})).collect::<Vec<_>>(),
            "verified_deliveries": self.verified.load(Ordering::Relaxed)
        })
    }
}

/// Record bounds shared by the oracle's writers.
pub const DATA_LIMITS: DataLimits = DataLimits {
    envelope: EnvelopeLimits {
        max_metadata_bytes: 16 * 1024,
        max_payload_bytes: 4096,
    },
    max_records: 4,
    max_parts: 4,
    max_record_bytes: 1024,
};

/// Larger packets for paced waves, up to 64 KiB per record.
const PACED_LIMITS: DataLimits = DataLimits {
    envelope: EnvelopeLimits {
        max_metadata_bytes: 64 * 1024,
        max_payload_bytes: 512 * 1024,
    },
    max_records: 256,
    max_parts: 1024,
    max_record_bytes: 64 * 1024,
};

/// Producer and consumer links to every configured broker under a fresh node
/// id, with room for the routes of `partitions` partitions.
pub fn links_config(
    checked: &CheckedConfig,
    partitions: usize,
    clock: SdkClock,
    limits: DataLimits,
) -> BrokerLinksConfig {
    let mut parameters =
        handshake::Parameters::streaming(limits, handshake::PRODUCER | handshake::CONSUMER)
            .unwrap();
    parameters.capabilities |= handshake::OWNER_ROUTING | handshake::OWNER_READ;
    let mut brokers = checked.broker_addresses().unwrap();
    // Simulated brokers believe the key a node ID names; inproc proves none.
    for broker in &mut brokers {
        broker.public_key = None;
    }
    let mut reader = ReaderLinkLimits {
        subscriptions: 8,
        bytes: 16 * 1024 * 1024,
        queue_messages: 4,
    };
    reader.bytes = reader
        .reservation_bytes(limits, brokers.len())
        .unwrap()
        .max(reader.bytes);
    BrokerLinksConfig {
        local: NodeId::from_bytes(*uuid::Uuid::now_v7().as_bytes()),
        key: None,
        brokers,
        parameters,
        requests: 12,
        control_bytes: (1024 * 1024).max(32 * limits.envelope.max_payload_bytes),
        routing_bytes: 1024 * 1024,
        append: Some(AppendLinkLimits {
            writers: 32,
            requests: 32,
            records: 32 * limits.max_records,
            bytes: (256 * 1024 * 1024).max(2048 * limits.envelope.max_payload_bytes),
        }),
        maximum_partitions: partitions,
        reader: Some(reader),
        request_timeout: Duration::from_secs(5),
        retry_interval: Duration::from_millis(10),
        clock,
    }
}

/// One small key per partition that the writer's keyed placement routes there.
fn partition_keys(writer: &SharedTopicWriter, partitions: u32) -> Vec<[u8; 4]> {
    (0..partitions)
        .map(|number| {
            (0_u32..1000)
                .map(u32::to_be_bytes)
                .find(|key| writer.metadata().keyed_partition(key).number == number)
                .unwrap()
        })
        .collect()
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("writer", &self.writer)
            .field("positions", &self.positions())
            .finish_non_exhaustive()
    }
}
