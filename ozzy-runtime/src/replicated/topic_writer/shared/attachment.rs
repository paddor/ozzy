//! Identity-only attachment, completed before caller admission.

use super::{
    BrokerLinks, Partition, ProducerId, ProducerIdentity, RetryPolicy, SharedTopicWriter,
    SharedTopicWriterConfig, TopicRoutes, TopicWriterError, Writer, WriterConfig, session,
};

impl SharedTopicWriter {
    /// Attach using broker-owned epochs and sequences. The previous process
    /// must be gone. Pending records from that process are not reconstructed.
    ///
    /// Two live writers of one identity would assign the same sequences twice.
    /// If the old one may still run, use [`Self::takeover`].
    ///
    /// Unlike [`Self::open`], this waits for the leader of every partition, one
    /// after the other, and keeps trying while a partition has none. It has no
    /// timeout beyond that of the topic lookup: bound it yourself. Canceling it
    /// is safe, and so is another attempt.
    ///
    /// # Errors
    ///
    /// [`TopicWriterError::Configuration`] when `identity` belongs to another
    /// topic, such as a deleted one whose name `name` is.
    pub async fn resume(
        links: &BrokerLinks,
        name: &str,
        identity: ProducerIdentity,
        config: SharedTopicWriterConfig,
        retry: RetryPolicy,
    ) -> Result<Self, TopicWriterError> {
        let routes = Self::identity_routes(links, name, identity, &config, retry).await?;
        let opening = Opening {
            producer: identity.producer,
            config,
            retry,
        };
        Self::attach(routes, opening, false).await
    }

    /// Fence every partition before admitting records. A failed attempt may
    /// already have fenced some partitions; another takeover is safe.
    ///
    /// Waits like [`Self::resume`], and fails like it. Once it returns, no
    /// partition stores another record of the old writer: its next APPEND is
    /// refused, which ends it. Records that it never saw confirmed may have
    /// been stored before that.
    pub async fn takeover(
        links: &BrokerLinks,
        name: &str,
        identity: ProducerIdentity,
        config: SharedTopicWriterConfig,
        retry: RetryPolicy,
    ) -> Result<Self, TopicWriterError> {
        let routes = Self::identity_routes(links, name, identity, &config, retry).await?;
        let opening = Opening {
            producer: identity.producer,
            config,
            retry,
        };
        Self::attach(routes, opening, true).await
    }

    /// Routes of topic `name`, once `identity` names it and `config` and
    /// `retry` are valid for it.
    async fn identity_routes(
        links: &BrokerLinks,
        name: &str,
        identity: ProducerIdentity,
        config: &SharedTopicWriterConfig,
        retry: RetryPolicy,
    ) -> Result<TopicRoutes, TopicWriterError> {
        retry
            .validate()
            .map_err(|_| TopicWriterError::Configuration)?;
        ProducerIdentity::from_bytes(identity.to_bytes())?;
        let metadata = links.topic(name).await?;
        if metadata.id() != identity.topic {
            return Err(TopicWriterError::Configuration);
        }
        config
            .writer(
                metadata
                    .partition(0)
                    .ok_or(TopicWriterError::Configuration)?
                    .incarnation,
                identity.producer,
                metadata.policy(),
            )
            .validate_shared()?;
        Ok(links.routes(metadata).await?)
    }

    async fn attach(
        routes: TopicRoutes,
        opening: Opening,
        takeover: bool,
    ) -> Result<Self, TopicWriterError> {
        let entries = Box::pin(opening.attach(&routes, 0, takeover)).await?;
        Ok(Self::new(routes, opening, entries))
    }
}

/// What a producer opens the writer of each partition with.
#[derive(Clone)]
pub(super) struct Opening {
    pub(super) producer: ProducerId,
    pub(super) config: SharedTopicWriterConfig,
    pub(super) retry: RetryPolicy,
}

impl Opening {
    /// Open or fence the producer on every partition of `routes` from number
    /// `first` on, then connect its writers at the broker's epoch and next
    /// sequence.
    pub(super) async fn attach(
        &self,
        routes: &TopicRoutes,
        first: usize,
        takeover: bool,
    ) -> Result<Vec<Partition>, TopicWriterError> {
        let (producer, retry) = (self.producer, self.retry);
        let policy = routes.metadata().policy();
        let mut entries = Vec::new();
        for number in first..routes.metadata().partition_count() {
            let number = u32::try_from(number).map_err(|_| TopicWriterError::Configuration)?;
            let lane = routes.writer_routes().await?;
            let opened = session::resolve(&lane, number, producer, takeover, retry).await?;
            let config = WriterConfig {
                producer_epoch: opened.epoch,
                next_sequence: opened.next_sequence,
                ..self.config.writer(opened.partition, producer, policy)
            };
            entries.push(Partition {
                number,
                target: opened.partition,
                writer: Writer::connect_shared(&lane, number, config, retry).await?,
            });
        }
        Ok(entries)
    }
}
