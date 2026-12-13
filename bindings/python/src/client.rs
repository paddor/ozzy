use crate::{
    awaitable::Awaitable,
    binding_error,
    config::Config,
    consumer::Consumer,
    execution::{Lease, Owner, Slot, borrow, wait},
    producer::Producer,
    sdk_error,
    values::Checkpoint,
};
use ozzy::WriterRuntime;
use ozzy_bindings::{Open, Session};
use pyo3::prelude::*;

/// The client's open: links and producer configuration, taken without
/// the client's lease so other threads may open handles meanwhile.
fn shared(client: &Bound<'_, Client>) -> PyResult<Open> {
    let mut this = borrow(client)?;
    this.0.get_mut()?.open().map_err(binding_error)
}

type Options = (String, Option<Checkpoint>, Option<Vec<u32>>);

#[pyclass(module = "ozzy._native")]
#[derive(Debug)]
pub(crate) struct Client(Slot<Session>);
impl Owner for Client {
    type State = Session;
    fn slot(&mut self) -> &mut Slot<Session> {
        &mut self.0
    }
}

#[pymethods]
impl Client {
    #[new]
    fn new(config: &Config) -> PyResult<Self> {
        let runtime = runtime(config.owner_threads)?;
        Ok(Self(Slot::new(Session::new((**config).clone(), runtime))))
    }
    fn connect(slf: Py<Self>, py: Python<'_>) -> PyResult<()> {
        let mut lease = Lease::take(slf)?;
        wait(py, lease.get_mut()?.connect(), None)?.map_err(binding_error)
    }
    fn aconnect(slf: Py<Self>) -> Awaitable {
        Awaitable::lifecycle(async move {
            let mut lease = Lease::take(slf)?;
            lease.get_mut()?.connect().await.map_err(binding_error)?;
            Ok(crate::awaitable::none())
        })
    }
    #[pyo3(signature = (topic, identity=None, takeover=false))]
    fn producer(
        slf: &Bound<'_, Self>,
        topic: String,
        identity: Option<Vec<u8>>,
        takeover: bool,
    ) -> PyResult<Producer> {
        let open = shared(slf)?;
        let opening = async move { Producer::open(&open, &topic, identity, takeover).await };
        wait(slf.py(), opening, None)?
    }
    #[pyo3(signature = (topic, identity=None, takeover=false))]
    fn aproducer(
        slf: Py<Self>,
        topic: String,
        identity: Option<Vec<u8>>,
        takeover: bool,
    ) -> Awaitable {
        Awaitable::lifecycle(async move {
            let open = Python::attach(|py| shared(slf.bind(py)))?;
            let producer = Producer::open(&open, &topic, identity, takeover).await?;
            Python::attach(|py| Py::new(py, producer).map(Py::into_any))
        })
    }
    fn consumer(slf: &Bound<'_, Self>, topic: String, options: Options) -> PyResult<Consumer> {
        let (start, checkpoint, partitions) = options;
        let open = shared(slf)?;
        let opening = Consumer::open(open, topic, start, checkpoint, partitions);
        wait(slf.py(), opening, None)?
    }
    fn aconsumer(slf: Py<Self>, topic: String, options: Options) -> Awaitable {
        let (start, checkpoint, partitions) = options;
        Awaitable::lifecycle(async move {
            let open = Python::attach(|py| shared(slf.bind(py)))?;
            let consumer = Consumer::open(open, topic, start, checkpoint, partitions).await?;
            Python::attach(|py| Py::new(py, consumer).map(Py::into_any))
        })
    }
    fn close(slf: Py<Self>, py: Python<'_>) -> PyResult<()> {
        let mut lease = Lease::take(slf)?;
        wait(py, close(lease.get_mut()?), None)?
    }
    fn aclose(slf: Py<Self>) -> Awaitable {
        Awaitable::lifecycle(async move {
            let mut lease = Lease::take(slf)?;
            close(lease.get_mut()?).await?;
            Ok(crate::awaitable::none())
        })
    }
}

/// Shut the client down. Dropping its owners joins SDK threads; callers run
/// this without the GIL.
async fn close(session: &mut Session) -> PyResult<()> {
    drop(session.shutdown().await.map_err(binding_error)?);
    Ok(())
}

fn runtime(owners: std::num::NonZeroUsize) -> PyResult<WriterRuntime> {
    #[cfg(test)]
    if let Some(context) = crate::tests::CONTEXT.with(|context| context.borrow().clone()) {
        return WriterRuntime::with_context_and_owners(context, owners).map_err(sdk_error);
    }
    WriterRuntime::with_owners(owners).map_err(sdk_error)
}
