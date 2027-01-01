use crate::{
    awaitable::Awaitable,
    binding_error,
    execution::{Lease, Owner, Slot, borrow, opened, ready, timeout, wait},
    sdk_error,
    values::Receipt,
};
use bytes::Bytes;
use ozzy::{MessageId, ProducerIdentity, RecordInput, SharedTopicPendingRecord, SharedTopicWriter};
use ozzy_bindings::{Open, Route, probe};
use pyo3::{
    buffer::PyBuffer,
    exceptions::{PyTypeError, PyValueError},
    prelude::*,
    pybacked::PyBackedBytes,
    types::{PyBytes, PyMemoryView},
};
use std::{sync::Arc, task::Poll};
use sync_wrapper::SyncWrapper;

/// One payload part: a borrowed immutable `bytes` view, or one copy of any
/// other byte buffer taken before admission.
#[derive(Debug)]
pub(crate) enum Part {
    Shared(PyBackedBytes),
    Copied(Vec<u8>),
}

impl<'py> FromPyObject<'_, 'py> for Part {
    type Error = PyErr;

    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        let py = obj.py();
        if let Ok(bytes) = obj.cast::<PyBytes>() {
            return Ok(Self::Shared(bytes.to_owned().into()));
        }
        if let Ok(buffer) = PyBuffer::<u8>::get(&obj) {
            let mut copy = vec![0; buffer.item_count()];
            buffer.copy_to_slice(py, &mut copy)?;
            return Ok(Self::Copied(copy));
        }
        if obj.is_instance_of::<PyMemoryView>() {
            // Typed views count bytes, not items; `bytes` flattens any format.
            let bytes = py
                .get_type::<PyBytes>()
                .call1((obj,))?
                .cast_into::<PyBytes>()?;
            return Ok(Self::Shared(bytes.into()));
        }
        Err(PyTypeError::new_err("payload parts must be bytes-like"))
    }
}

impl Part {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Shared(body) => body,
            Self::Copied(body) => body,
        }
    }
    /// The record of this one part. A `bytes` view is copied into the
    /// producer's reused buffers.
    fn record(self, id: MessageId, writer: &mut SharedTopicWriter) -> RecordInput {
        match self {
            Self::Shared(body) => writer.copy_record(id, &body),
            // Unique storage moves into admission without another copy.
            Self::Copied(body) => RecordInput::single(id, Bytes::from(body)),
        }
    }
}

#[derive(Debug, FromPyObject)]
pub(crate) enum Payload {
    #[pyo3(transparent)]
    Single(Part),
    #[pyo3(transparent)]
    Multipart(Vec<Part>),
}
impl Payload {
    fn record(self, id: MessageId, writer: &mut SharedTopicWriter) -> RecordInput {
        match self {
            Self::Single(part) => part.record(id, writer),
            Self::Multipart(mut parts) if parts.len() == 1 => parts.remove(0).record(id, writer),
            Self::Multipart(parts) => {
                let parts: Vec<_> = parts.iter().map(Part::as_slice).collect();
                writer.copy_parts(id, &parts)
            }
        }
    }
}

/// A topic writer, `None` once its close began.
#[pyclass(module = "ozzy._native")]
#[derive(Debug)]
pub(crate) struct Producer(SyncWrapper<Slot<Option<SharedTopicWriter>>>);
impl Owner for Producer {
    type State = Option<SharedTopicWriter>;
    fn slot(&mut self) -> &mut Slot<Self::State> {
        self.0.get_mut()
    }
}

impl Producer {
    pub(crate) async fn open(
        open: &Open,
        topic: &str,
        identity: Option<Vec<u8>>,
        takeover: bool,
    ) -> PyResult<Self> {
        let identity = identity
            .map(|identity| {
                let bytes = identity
                    .try_into()
                    .map_err(|_| PyValueError::new_err("identity must be 32 bytes"))?;
                ProducerIdentity::from_bytes(bytes).map_err(sdk_error)
            })
            .transpose()?;
        let writer = open
            .producer(topic, identity, takeover)
            .await
            .map_err(binding_error)?;
        Ok(Self(SyncWrapper::new(Slot::new(Some(writer)))))
    }
}

/// A record's routing key or its partition; neither leaves it to the SDK.
type Destination = (Option<Vec<u8>>, Option<u32>);

/// A record's message ID and due time, each optional.
type Identity = (Option<Vec<u8>>, Option<u64>);

/// A validated record, built once the producer handle is at hand.
#[derive(Debug)]
struct Admission {
    parts: Payload,
    id: MessageId,
    due: Option<u64>,
}
impl Admission {
    /// Build the record (one payload copy), held until its due time when given.
    fn record(self, writer: &mut SharedTopicWriter) -> RecordInput {
        let record = self.parts.record(self.id, writer);
        match self.due {
            Some(due) => record.with_due_millis(due),
            None => record,
        }
    }
}

/// Validate routing and identity before any wait.
fn admission(
    parts: Payload,
    (id, due): Identity,
    destination: Destination,
) -> PyResult<(Admission, Destination)> {
    if destination.0.is_some() && destination.1.is_some() {
        return Err(PyValueError::new_err(
            "key and partition are mutually exclusive",
        ));
    }
    let id = match id {
        Some(id) => {
            let bytes: [u8; 16] = id
                .try_into()
                .map_err(|_| PyValueError::new_err("message ID must be 16 bytes"))?;
            if bytes == [0; 16] {
                return Err(PyValueError::new_err("message ID must be nonzero"));
            }
            MessageId::from_bytes(bytes)
        }
        None => MessageId::new(),
    };
    Ok((Admission { parts, id, due }, destination))
}

async fn send(
    writer: &mut SharedTopicWriter,
    record: RecordInput,
    destination: Destination,
) -> PyResult<PendingRecord> {
    let route = match destination {
        (_, Some(partition)) => Route::Partition(partition),
        (Some(ref key), None) => Route::Key(key),
        (None, None) => Route::Auto,
    };
    let pending = ozzy_bindings::send(writer, record, route)
        .await
        .map_err(binding_error)?;
    Ok(PendingRecord(Slot::new(Arc::new(pending))))
}

#[pymethods]
impl Producer {
    #[getter]
    fn identity<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyBytes>> {
        let identity = {
            let mut this = borrow(slf)?;
            let writer = opened(this.slot().get_mut()?)?;
            writer.identity().to_bytes()
        };
        Ok(PyBytes::new(slf.py(), &identity))
    }
    #[getter]
    fn partition_count(slf: &Bound<'_, Self>) -> PyResult<usize> {
        let mut this = borrow(slf)?;
        Ok(opened(this.slot().get_mut()?)?.metadata().partition_count())
    }
    #[pyo3(signature = (parts, identity, destination, timeout=None))]
    fn send(
        slf: Bound<'_, Self>,
        parts: Payload,
        identity: Identity,
        destination: Destination,
        timeout: Option<f64>,
    ) -> PyResult<PendingRecord> {
        let timeout = self::timeout(timeout)?;
        let (admission, destination) = admission(parts, identity, destination)?;
        let py = slf.py();
        let mut lease = Lease::take(slf.unbind())?;
        let writer = opened(lease.get_mut()?)?;
        let record = admission.record(writer);
        ready(py, send(writer, record, destination), timeout)?
    }
    fn try_send(
        slf: &Bound<'_, Self>,
        parts: Payload,
        identity: Identity,
        destination: Destination,
    ) -> PyResult<Option<PendingRecord>> {
        // The Rust SDK assigns a sequence only on successful admission.
        // A pending probe is canceled before the asyncio fallback polls again.
        let (admission, destination) = admission(parts, identity, destination)?;
        let mut this = borrow(slf)?;
        let writer = opened(this.slot().get_mut()?)?;
        let record = admission.record(writer);
        match probe(send(writer, record, destination)) {
            Poll::Ready(result) => result.map(Some),
            Poll::Pending => Ok(None),
        }
    }
    fn asend(
        slf: Py<Self>,
        parts: Payload,
        identity: Identity,
        destination: Destination,
    ) -> PyResult<Awaitable> {
        let (admission, destination) = admission(parts, identity, destination)?;
        Ok(Awaitable::hot(async move {
            let mut lease = Lease::take(slf)?;
            let writer = opened(lease.get_mut()?)?;
            let record = admission.record(writer);
            let pending = send(writer, record, destination).await?;
            Python::attach(|py| Py::new(py, pending).map(Py::into_any))
        }))
    }
    /// Capture the admitted prefix, then wait without holding the handle,
    /// so other callers may keep sending meanwhile.
    #[pyo3(signature = (timeout=None))]
    fn flush(slf: &Bound<'_, Self>, timeout: Option<f64>) -> PyResult<()> {
        let timeout = self::timeout(timeout)?;
        let flushed = {
            let mut this = borrow(slf)?;
            opened(this.slot().get_mut()?)?.flush()
        };
        wait(slf.py(), flushed, timeout)?.map_err(sdk_error)
    }
    fn aflush(slf: &Bound<'_, Self>) -> PyResult<Awaitable> {
        let flushed = {
            let mut this = borrow(slf)?;
            opened(this.slot().get_mut()?)?.flush()
        };
        Ok(Awaitable::hot(async move {
            flushed.await.map_err(sdk_error)?;
            Ok(crate::awaitable::none())
        }))
    }
    /// The writer leaves the slot first, so an interrupted close drops it and
    /// gives its unconfirmed records up, and later calls find a closed handle.
    fn close(slf: &Bound<'_, Self>) -> PyResult<()> {
        let writer = {
            let mut this = borrow(slf)?;
            this.slot().get_mut()?.take()
        };
        if let Some(writer) = writer {
            wait(slf.py(), writer.close(), None)?.map_err(sdk_error)?;
        }
        Ok(())
    }
    fn aclose(slf: Py<Self>) -> Awaitable {
        Awaitable::lifecycle(async move {
            // Seal on first poll, as an unawaited close leaves the writer open.
            let writer = Python::attach(|py| {
                let mut this = borrow(slf.bind(py))?;
                this.slot().get_mut().map(Option::take)
            })?;
            if let Some(writer) = writer {
                writer.close().await.map_err(sdk_error)?;
            }
            Ok(crate::awaitable::none())
        })
    }
}

/// A record that was sent, and the way to learn that it is stored.
///
/// The SDK sends it whether anyone asks or not: dropping this object or
/// canceling a wait withdraws nothing. It may be used from several threads at
/// once, and after its producer is closed.
#[pyclass(module = "ozzy._native", frozen)]
#[derive(Debug)]
pub(crate) struct PendingRecord(Slot<Arc<SharedTopicPendingRecord>, false>);

#[pymethods]
impl PendingRecord {
    /// UUID of the topic. One created again under the same name has another.
    #[getter]
    fn topic_id(&self) -> PyResult<String> {
        Ok(self.0.get()?.topic().to_string())
    }
    /// Partition the record goes to. It does not change on retries.
    #[getter]
    fn partition(&self) -> PyResult<u32> {
        Ok(self.0.get()?.partition())
    }
    /// Number by which the brokers recognize a retry of this record.
    ///
    /// It counts per producer and partition, and is not the record's offset:
    /// that comes with the receipt.
    #[getter]
    fn sequence(&self) -> PyResult<u64> {
        Ok(self.0.get()?.sequence())
    }
    /// Wait until the record is stored durably: by the sole broker, or two of
    /// three.
    ///
    /// The SDK retries through broken connections and leader changes for as
    /// long as it takes, so this waits without a limit while the brokers are
    /// away. After timeout seconds it raises `TimeoutError`, which stops only
    /// this wait. `OzzyError` means that the record failed for good; it may be
    /// stored nevertheless.
    ///
    /// Waiting for each record before sending the next makes a batch of every
    /// record. Send several first, and then wait for them.
    #[pyo3(signature = (timeout=None))]
    fn confirmed(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Receipt> {
        let timeout = self::timeout(timeout)?;
        let pending = self.0.get()?;
        let result = match pending.try_confirmed() {
            Some(result) => result,
            None => wait(py, pending.confirmed(), timeout)?,
        };
        result.map(Receipt::from).map_err(sdk_error)
    }
    /// As `confirmed()`, for asyncio. Canceling it stops only this wait.
    fn aconfirmed(&self) -> PyResult<Awaitable> {
        let pending = self.0.get()?.clone();
        Ok(Awaitable::hot(async move {
            let receipt = pending.confirmed().await.map_err(sdk_error)?;
            Python::attach(|py| Py::new(py, Receipt::from(receipt)).map(Py::into_any))
        }))
    }
    /// The receipt, or None while the record is not confirmed yet.
    ///
    /// Raises `OzzyError` if the record failed for good; it may be stored
    /// nevertheless.
    fn try_confirmed(&self) -> PyResult<Option<Receipt>> {
        self.0
            .get()?
            .try_confirmed()
            .map(|result| result.map(Receipt::from).map_err(sdk_error))
            .transpose()
    }
}
