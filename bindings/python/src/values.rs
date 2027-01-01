use ozzy::{
    AppendDisposition, MessageId, Offset, PartitionIncarnation, Policy, SharedTopicReceipt,
    TopicCheckpoint, TopicId, TopicRecord,
};
use pyo3::{
    exceptions::PyValueError,
    prelude::*,
    types::{PyBytes, PyTuple},
};

/// Proof that a record is stored, and where.
///
/// It says nothing about consumers: they may get the record later, or more than
/// once after a restart.
#[pyclass(module = "ozzy._native", frozen)]
#[derive(Debug)]
pub(crate) struct Receipt(SharedTopicReceipt);
impl From<SharedTopicReceipt> for Receipt {
    fn from(receipt: SharedTopicReceipt) -> Self {
        Self(receipt)
    }
}
#[pymethods]
impl Receipt {
    /// UUID of the topic. One created again under the same name has another.
    #[getter]
    fn topic_id(&self) -> String {
        self.0.topic.to_string()
    }
    /// Partition the record is stored in.
    #[getter]
    fn partition(&self) -> u32 {
        self.0.partition
    }
    /// UUID of this creation of the partition.
    #[getter]
    fn incarnation(&self) -> String {
        self.0.record.partition.to_string()
    }
    /// Position of the record in its partition, as `Record.offset` of a
    /// consumer.
    ///
    /// For a `scheduled` record it is the schedule sequence instead; the record
    /// gets its offset when it is released.
    #[getter]
    fn offset(&self) -> u64 {
        self.0.record.offset
    }
    /// Message ID of the record: the one sent with it, or the one generated.
    #[getter]
    fn message_id(&self) -> String {
        self.0.record.message_id.to_string()
    }
    /// UUID of the producer that sent the record.
    #[getter]
    fn producer_id(&self) -> String {
        self.0.record.key.producer_id.to_string()
    }
    /// Generation of the producer on this partition. A takeover advances it.
    #[getter]
    fn producer_epoch(&self) -> u64 {
        self.0.record.key.producer_epoch
    }
    /// Ownership fence of the partition that the record was sent under.
    ///
    /// It does not change with the partition's leader.
    #[getter]
    fn owner_epoch(&self) -> u64 {
        self.0.record.owner_epoch
    }
    /// The record's `PendingRecord.sequence`.
    #[getter]
    fn sequence(&self) -> u64 {
        self.0.record.key.first_sequence
    }
    /// What the brokers did with the record.
    ///
    /// `stored`: it is a new record. `duplicate`: it was not stored again, as
    /// the partition has one with the same message ID, whose offset this
    /// receipt has; only on a topic with deduplication, and within its window.
    /// `scheduled`: it is stored, but held back from consumers until its due
    /// time.
    #[getter]
    fn disposition(&self) -> &'static str {
        match self.0.record.disposition {
            AppendDisposition::Stored => "stored",
            AppendDisposition::Duplicate => "duplicate",
            AppendDisposition::Scheduled => "scheduled",
            _ => "unknown",
        }
    }
    /// Which copies were durable when the record was confirmed.
    ///
    /// `local_durable`: that of the only broker, without failover.
    /// `quorum_durable`: those of two of the three brokers.
    #[getter]
    fn policy(&self) -> &'static str {
        match self.0.record.policy {
            Policy::LocalDurable => "local_durable",
            Policy::QuorumDurable => "quorum_durable",
        }
    }
}

/// One record from a consumer. Partition and offset together say where it is.
///
/// Its payload is a copy, so keeping a record does not occupy the SDK's receive
/// buffers, and it stays valid after the consumer is closed.
#[pyclass(module = "ozzy._native", frozen)]
#[derive(Debug)]
pub(crate) struct Record {
    topic: TopicId,
    partition: u32,
    incarnation: PartitionIncarnation,
    offset: Offset,
    message_id: MessageId,
    parts: Py<PyTuple>,
}
impl Record {
    /// Copy the payload, releasing the record's receive-frame alias at once.
    pub(crate) fn new(py: Python<'_>, record: TopicRecord) -> PyResult<Self> {
        let TopicRecord {
            topic,
            partition,
            incarnation,
            offset,
            message_id,
            payload,
        } = record;
        let parts = PyTuple::new(py, payload.iter().map(|part| PyBytes::new(py, part)))?;
        drop(payload);
        Ok(Self {
            topic,
            partition,
            incarnation,
            offset,
            message_id,
            parts: parts.unbind(),
        })
    }
}
#[pymethods]
impl Record {
    /// UUID of the topic. One created again under the same name has another.
    #[getter]
    fn topic_id(&self) -> String {
        self.topic.to_string()
    }
    /// Partition the record is stored in.
    #[getter]
    fn partition(&self) -> u32 {
        self.partition
    }
    /// UUID of this creation of the partition.
    #[getter]
    fn incarnation(&self) -> String {
        self.incarnation.to_string()
    }
    /// Position of the record in its partition, counted from zero over all
    /// producers.
    #[getter]
    fn offset(&self) -> u64 {
        self.offset.get()
    }
    /// Message ID the producer gave the record, or the SDK generated.
    ///
    /// The same event sent twice has one ID, so it can serve to recognize a
    /// repeat.
    #[getter]
    fn message_id(&self) -> String {
        self.message_id.to_string()
    }
    /// The payload's parts, as they were sent: one for a plain `bytes` payload.
    #[getter]
    fn parts(&self, py: Python<'_>) -> Py<PyTuple> {
        self.parts.clone_ref(py)
    }
}

/// Native checkpoint: a topic UUID and first undelivered partition offsets.
#[pyclass(module = "ozzy._native", frozen, from_py_object)]
#[derive(Debug, Clone)]
pub(crate) struct Checkpoint(pub(crate) TopicCheckpoint);
#[pymethods]
impl Checkpoint {
    /// Construct from a 16-byte topic UUID and (partition, next offset) pairs.
    #[new]
    fn new(topic_id: Vec<u8>, positions: Vec<(u32, u64)>) -> PyResult<Self> {
        let topic_id = topic_id
            .try_into()
            .map_err(|_| PyValueError::new_err("topic ID must be 16 bytes"))?;
        Ok(Self(TopicCheckpoint {
            topic: TopicId::from_bytes(topic_id),
            positions: positions
                .into_iter()
                .map(|(p, o)| (p, Offset::new(o)))
                .collect(),
        }))
    }
    /// Topic UUID, formatted on access.
    #[getter]
    fn topic_id(&self) -> String {
        self.0.topic.to_string()
    }
    /// Numeric partitions and their first undelivered offsets.
    #[getter]
    fn positions(&self) -> Vec<(u32, u64)> {
        self.0
            .positions
            .iter()
            .map(|&(p, o)| (p, o.get()))
            .collect()
    }
}
