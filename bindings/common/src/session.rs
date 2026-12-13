//! A client's SDK runtime and broker links, and the handles opened over them.

use crate::{Config, Error, Group};
use ozzy::{
    BrokerLinks, GroupReader, GroupReaderConfig, ProducerIdentity, ReaderStart, RecordInput,
    RetryPolicy, SharedTopicPendingRecord, SharedTopicWriter, SharedTopicWriterConfig, TopicReader,
    TopicReaderConfig, WriterRuntime,
};
use std::{
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};

/// A client: its SDK runtime and, once connected, its broker links.
#[derive(Debug)]
pub struct Session {
    runtime: Option<WriterRuntime>,
    links: Option<BrokerLinks>,
    config: Config,
    closed: bool,
}

impl Session {
    /// A session over `runtime`, which takes the configured codec. It
    /// connects on [`Self::connect`].
    pub fn new(config: Config, runtime: WriterRuntime) -> Self {
        Self {
            runtime: Some(config.codec(runtime)),
            links: None,
            config,
            closed: false,
        }
    }

    /// Connect the broker links once; later calls do nothing.
    pub async fn connect(&mut self) -> Result<(), Error> {
        if self.closed {
            return Err(Error::Closed("client is closed"));
        }
        if self.links.is_none() {
            let runtime = self
                .runtime
                .as_ref()
                .ok_or(Error::Closed("client is closed"))?;
            let links = BrokerLinks::connect(runtime, self.config.links.clone())
                .await
                .map_err(Error::sdk)?;
            self.links = Some(links);
        }
        Ok(())
    }

    /// The links and producer configuration for one open. The open waits
    /// without the session, so other operations may use it meanwhile.
    pub fn open(&self) -> Result<Open, Error> {
        Ok(Open {
            links: self
                .links
                .as_ref()
                .ok_or(Error::Closed("client is closed"))?
                .clone(),
            writer: self.config.writer.clone(),
        })
    }

    /// Shut the links down and hand back the SDK owners. Dropping them joins
    /// SDK and transport threads, so drop them where blocking is allowed. The
    /// session cannot connect again, even if the shutdown fails.
    pub async fn shutdown(&mut self) -> Result<Owners, Error> {
        self.closed = true;
        if let Some(links) = &self.links {
            links.shutdown().await.map_err(Error::sdk)?;
        }
        Ok(Owners {
            _links: self.links.take(),
            _runtime: self.runtime.take(),
        })
    }
}

/// The SDK owners of a shut-down session. Dropping them joins threads.
#[derive(Debug)]
pub struct Owners {
    _links: Option<BrokerLinks>,
    _runtime: Option<WriterRuntime>,
}

/// A clone of a client's links and producer configuration for one open.
#[derive(Clone, Debug)]
pub struct Open {
    links: BrokerLinks,
    writer: SharedTopicWriterConfig,
}

impl Open {
    /// Open a producer: a new one, or with `identity` resume or take over
    /// that producer's partition sessions.
    pub async fn producer(
        &self,
        topic: &str,
        identity: Option<ProducerIdentity>,
        takeover: bool,
    ) -> Result<SharedTopicWriter, Error> {
        let (links, config) = (&self.links, self.writer.clone());
        let retry = RetryPolicy::default();
        match identity {
            Some(identity) if takeover => {
                SharedTopicWriter::takeover(links, topic, identity, config, retry).await
            }
            Some(identity) => {
                SharedTopicWriter::resume(links, topic, identity, config, retry).await
            }
            None if takeover => return Err(Error::Invalid("takeover requires an identity".into())),
            None => SharedTopicWriter::open(links, topic, config, retry).await,
        }
        .map_err(Error::sdk)
    }

    /// Open a topic reader from `start`, over `partitions` or all of them.
    pub async fn reader(
        self,
        topic: &str,
        start: ReaderStart,
        partitions: Option<Vec<u32>>,
    ) -> Result<TopicReader, Error> {
        let config = TopicReaderConfig {
            start,
            partitions,
            ..Default::default()
        };
        TopicReader::open(self.links, topic, config)
            .await
            .map_err(Error::sdk)
    }

    /// Join consumer group `name` on `topic`.
    pub async fn group(
        self,
        topic: &str,
        name: &str,
        config: GroupReaderConfig,
    ) -> Result<Group, Error> {
        let reader = GroupReader::open(self.links, topic, name, config)
            .await
            .map_err(Error::sdk)?;
        Ok(Group::new(reader))
    }
}

/// Where a producer sends one record.
#[derive(Clone, Copy, Debug)]
pub enum Route<'a> {
    /// Keyless: the producer's current partition.
    Auto,
    /// The partition this key hashes to.
    Key(&'a [u8]),
    /// One numeric partition.
    Partition(u32),
}

/// Admit `record` along `route`. The returned observer confirms it.
pub async fn send(
    writer: &mut SharedTopicWriter,
    record: RecordInput,
    route: Route<'_>,
) -> Result<SharedTopicPendingRecord, Error> {
    match route {
        Route::Auto => writer.send(record, None).await,
        Route::Key(key) => writer.send(record, Some(key)).await,
        Route::Partition(partition) => writer.send_to_partition(record, partition).await,
    }
    .map_err(Error::sdk)
}

/// Poll `future` once, without registering a waker, and drop it if it is not
/// ready. Bindings use it for a fast path: a send that would wait assigns no
/// sequence and keeps no input, and a read that would wait takes nothing.
pub fn probe<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future)
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}
