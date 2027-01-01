use ozzy::{
    GroupReaderConfig, ProducerIdentity, ReaderStart, RecordInput, SharedTopicPendingRecord,
    SharedTopicReceipt, SharedTopicWriter, TopicReader, TopicRecord, WriterError, WriterRuntime,
};
use ozzy_bindings::{Error, Open, Route, Session};
use std::{future::Future, pin::Pin, sync::Arc};

/// A producer's captured flush prefix; it borrows no handle while waiting.
pub(crate) struct Flush(pub(crate) Pin<Box<dyn Future<Output = Result<(), WriterError>> + Send>>);
impl std::fmt::Debug for Flush {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Flush")
    }
}

/// The last delivered record, kept until the next exclusive call so Java can
/// copy its payload views.
#[derive(Debug, Default)]
pub(crate) struct Delivered {
    last: Option<TopicRecord>,
    parts: Vec<[u64; 2]>,
}
impl Delivered {
    pub(crate) fn clear(&mut self) {
        self.last = None;
    }
    /// Keep `record` and return its metadata words with the part views.
    pub(crate) fn hold(&mut self, record: TopicRecord) -> [u64; 16] {
        self.parts.clear();
        self.parts.extend(
            record
                .payload
                .iter()
                .map(|p| [p.as_ptr() as u64, p.len() as u64]),
        );
        let mut words = crate::values::record(&record);
        words[9] = self.parts.as_ptr() as u64;
        self.last = Some(record);
        words
    }
}
#[derive(Debug)]
pub(crate) struct Consumer {
    pub(crate) reader: TopicReader,
    pub(crate) delivered: Delivered,
}
/// A group member and the record Java is still copying.
#[derive(Debug)]
pub(crate) struct Group {
    pub(crate) member: ozzy_bindings::Group,
    pub(crate) delivered: Delivered,
}
#[derive(Debug)]
pub(crate) enum Handle {
    Client(Session),
    Producer(Option<SharedTopicWriter>),
    Consumer(Consumer),
    Group(Box<Group>),
}
/// One asynchronous operation with its arguments, read from Java in the call
/// that starts it. Opens carry the client's shared links and need no handle;
/// neither do a flush and a confirmation, which wait for what they captured.
#[derive(Debug)]
pub(crate) enum Request {
    Connect(Box<ozzy_bindings::Config>),
    /// Topic, identity to resume, and whether to take it over.
    Producer(Open, String, Option<ProducerIdentity>, bool),
    Consumer(Open, String, ReaderStart, Option<Vec<u32>>),
    /// Topic and group name.
    Group(Open, String, String, Box<GroupReaderConfig>),
    /// Record, routing key, and partition.
    Send(RecordInput, Option<Vec<u8>>, Option<u32>),
    Flush(Flush),
    Next,
    Confirm(Arc<SharedTopicPendingRecord>),
    Close,
}
#[derive(Debug)]
pub(crate) enum Value {
    Unit,
    Handle(Box<Handle>),
    /// Shared immutable observer; Java owns one strong count per pointer.
    Pending(Arc<SharedTopicPendingRecord>),
    Receipt(SharedTopicReceipt),
    Record(TopicRecord),
}

/// Run `request`. `handle` is the one the operation has to itself, if it needs
/// one; it stays in place when this future is dropped.
pub(crate) async fn run(
    handle: &mut Option<Box<Handle>>,
    request: Request,
) -> Result<Value, Error> {
    let opened = |handle: Handle| Ok(Value::Handle(Box::new(handle)));
    match request {
        Request::Connect(config) => {
            let runtime = runtime(config.owner_threads).map_err(Error::sdk)?;
            let mut session = Session::new(*config, runtime);
            session.connect().await?;
            opened(Handle::Client(session))
        }
        Request::Confirm(pending) => pending
            .confirmed()
            .await
            .map(Value::Receipt)
            .map_err(Error::sdk),
        Request::Flush(Flush(flushed)) => flushed.await.map(|()| Value::Unit).map_err(Error::sdk),
        Request::Producer(open, topic, identity, takeover) => {
            let writer = open.producer(&topic, identity, takeover).await?;
            opened(Handle::Producer(Some(writer)))
        }
        Request::Consumer(open, topic, start, partitions) => {
            let reader = open.reader(&topic, start, partitions).await?;
            opened(Handle::Consumer(Consumer {
                reader,
                delivered: Delivered::default(),
            }))
        }
        Request::Group(open, topic, name, config) => {
            let member = open.group(&topic, &name, *config).await?;
            opened(Handle::Group(Box::new(Group {
                member,
                delivered: Delivered::default(),
            })))
        }
        request => {
            operate(
                handle
                    .as_deref_mut()
                    .ok_or_else(|| Error::sdk("missing native handle"))?,
                request,
            )
            .await
        }
    }
}
async fn operate(handle: &mut Handle, request: Request) -> Result<Value, Error> {
    match (handle, request) {
        (Handle::Producer(writer), Request::Send(record, key, partition)) => {
            let writer = writer.as_mut().ok_or(Error::Closed("producer is closed"))?;
            let pending = ozzy_bindings::send(writer, record, route(key.as_deref(), partition));
            Ok(Value::Pending(Arc::new(pending.await?)))
        }
        (Handle::Consumer(consumer), Request::Next) => {
            consumer.delivered.clear();
            consumer
                .reader
                .next()
                .await
                .map(Value::Record)
                .map_err(Error::from)
        }
        (Handle::Group(group), Request::Next) => {
            group.delivered.clear();
            Ok(Value::Record(group.member.next().await?))
        }
        (handle, Request::Close) => close(handle).await.map(|()| Value::Unit),
        _ => Err(Error::sdk("operation does not match native handle")),
    }
}
/// A partition wins over a key; neither sends keyless.
pub(crate) fn route(key: Option<&[u8]>, partition: Option<u32>) -> Route<'_> {
    match (partition, key) {
        (Some(partition), _) => Route::Partition(partition),
        (None, Some(key)) => Route::Key(key),
        (None, None) => Route::Auto,
    }
}
async fn close(handle: &mut Handle) -> Result<(), Error> {
    match handle {
        Handle::Client(session) => {
            // The last owners join SDK and transport threads. Drop them on a
            // blocking thread so the shared binding executor keeps running.
            let owners = session.shutdown().await?;
            crate::execution::blocking(move || drop(owners))?
                .await
                .map_err(Error::sdk)?;
            Ok(())
        }
        Handle::Producer(writer) => {
            if let Some(writer) = writer.take() {
                writer.close().await.map_err(Error::sdk)?;
            }
            Ok(())
        }
        Handle::Consumer(consumer) => {
            consumer.delivered.clear();
            consumer.reader.close().await.map_err(Error::sdk)
        }
        Handle::Group(group) => {
            group.delivered.clear();
            Ok(group.member.close().await?)
        }
    }
}
fn runtime(owners: std::num::NonZeroUsize) -> std::io::Result<WriterRuntime> {
    #[cfg(test)]
    if let Some(context) = crate::tests::context() {
        return WriterRuntime::with_context_and_owners(context, owners);
    }
    WriterRuntime::with_owners(owners)
}
