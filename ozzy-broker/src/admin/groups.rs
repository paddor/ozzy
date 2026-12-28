//! What an operator does to consumer groups. Brokers never send group requests
//! to each other, so the admin owner uses its own client link to every broker,
//! as the SDK does. A deletion fences the group on each partition's leader, then
//! frees the name on its coordinator's leader. A reset moves the group on each
//! partition's leader.

use super::{access::Asker, failure, send};
use crate::{CheckedConfig, StartupError, checked::ClientIds};
use omq_tokio::{Context, IdentitySocket};
use ozzy_proto::{
    EnvelopeLimits, NodeId, Offset,
    admin::{RefusalKind, Reply},
    data::DataLimits,
    group::Start,
    handshake,
};
use ozzy_runtime::{
    profiling,
    replicated::{BrokerLinkError, BrokerLinks, BrokerLinksConfig, TopicRoutes, WriterRuntime},
};
use std::time::Duration;
use tokio::task::JoinHandle;

/// How long one change may take. The same change again finishes a cut one.
const DEADLINE: Duration = Duration::from_secs(60);
/// Partitions whose offset the log of a reset names. A log message has room
/// for 256 bytes.
const LOGGED: usize = 8;
/// Group inspection and plans are control metadata; no record reaches this
/// link.
const LIMITS: DataLimits = DataLimits {
    envelope: EnvelopeLimits {
        max_metadata_bytes: 64 * 1024,
        max_payload_bytes: 4096,
    },
    max_records: 1,
    max_parts: 1,
    max_record_bytes: 4096,
};

/// A group by its name.
#[derive(Debug)]
pub(super) struct Group {
    pub(super) topic: String,
    pub(super) name: String,
}

impl std::fmt::Display for Group {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.topic, self.name)
    }
}

/// What happens to a group.
#[derive(Clone, Copy, Debug)]
pub(super) enum Change {
    Delete,
    /// It goes on from `to` on one partition, or on all.
    Reset {
        partition: Option<u32>,
        to: Start,
    },
}

/// Runs one group change at a time beside the admin requests.
#[derive(Debug)]
pub(super) struct Changer {
    context: Context,
    /// The admin endpoint, to reply when a change ends.
    replies: IdentitySocket,
    /// The link of every change, under a fresh client ID each time.
    config: BrokerLinksConfig,
    ids: ClientIds,
    /// Started by the first change; its SDK thread then idles.
    runtime: Option<WriterRuntime>,
    running: Option<JoinHandle<()>>,
}

impl Changer {
    pub(super) fn new(
        checked: &CheckedConfig,
        context: &Context,
        clock: ozzy_runtime::replicated::SdkClock,
        key: Option<&ozzy_runtime::SecretKey>,
        replies: IdentitySocket,
    ) -> Result<Self, StartupError> {
        let mut parameters =
            handshake::Parameters::group(LIMITS, handshake::CONSUMER).map_err(failure)?;
        parameters.capabilities |= handshake::OWNER_ROUTING;
        // Room for the routes of any topic: a created one has at most the
        // class's partitions.
        let class = checked.deployment.deployment().runtime_topics;
        let partitions =
            checked.plan.partitions.len() + class.map_or(0, |class| class.max_partitions);
        let mut config = BrokerLinksConfig {
            local: NodeId::from_bytes([0; 16]),
            key: key.cloned(),
            brokers: checked.own_addresses(key)?,
            parameters,
            requests: 4,
            control_bytes: 0,
            routing_bytes: TopicRoutes::reservation_bytes(partitions)
                .ok_or_else(|| failure("group change routing overflow"))?,
            append: None,
            reader: None,
            maximum_partitions: partitions,
            request_timeout: Duration::from_secs(5),
            retry_interval: Duration::from_millis(100),
            clock,
        };
        config.control_bytes = config
            .control_reservation_bytes()
            .ok_or_else(|| failure("group change control overflow"))?;
        Ok(Self {
            context: context.clone(),
            replies,
            config,
            ids: checked.client_ids()?,
            runtime: None,
            running: None,
        })
    }

    /// Start `change` of `group`. `asker` gets the reply when it ends. Refused
    /// while another one runs.
    pub(super) fn start(
        &mut self,
        asker: Asker,
        group: Group,
        change: Change,
    ) -> Result<(), Reply> {
        if self
            .running
            .as_ref()
            .is_some_and(|task| !task.is_finished())
        {
            return Err(Reply::refused(
                RefusalKind::Busy,
                "another group is being changed",
            ));
        }
        let socket = self.replies.clone();
        let runtime = if let Some(runtime) = &self.runtime {
            runtime.clone()
        } else {
            let runtime = WriterRuntime::with_context(self.context.clone()).map_err(|error| {
                Reply::refused(RefusalKind::Failed, format!("SDK runtime: {error}"))
            })?;
            self.runtime.insert(runtime).clone()
        };
        let mut config = self.config.clone();
        config.local = self.ids.fresh();
        self.running = Some(tokio::spawn(async move {
            let done = tokio::time::timeout(DEADLINE, change.apply(&runtime, config, &group));
            let reply = match done.await {
                Ok(Ok((reply, done))) => {
                    if let Some(done) = done {
                        let done = format!("{} {done}", asker.caller);
                        profiling::log(profiling::Level::Info, &done);
                    }
                    reply
                }
                Ok(Err(error)) => {
                    Reply::refused(RefusalKind::Failed, format!("group {group}: {error}"))
                }
                Err(_) => {
                    let wait = DEADLINE.as_secs();
                    let why = format!("group {group}: no result in {wait} s; repeat it to finish");
                    Reply::refused(RefusalKind::Failed, why)
                }
            };
            send(&socket, &asker, &reply);
        }));
        Ok(())
    }

    /// Stop a running change, which may be half done; the same one again
    /// finishes it.
    pub(super) fn stop(&mut self) {
        if let Some(task) = self.running.take() {
            task.abort();
        }
    }
}

impl Change {
    /// The reply, and what happened for the log.
    async fn apply(
        self,
        runtime: &WriterRuntime,
        config: BrokerLinksConfig,
        group: &Group,
    ) -> Result<(Reply, Option<String>), BrokerLinkError> {
        let links = BrokerLinks::connect(runtime, config).await?;
        let Group { topic, name } = group;
        let applied = match self {
            Self::Delete => links.delete_group(topic, name).await.map(|deleted| {
                let done = deleted.map(|id| format!("deleted consumer group {group} ({id})"));
                (Reply::GroupDeleted(deleted), done)
            }),
            Self::Reset { partition, to } => {
                let reset = links.reset_group(topic, name, partition, to).await;
                reset.map(|reset| {
                    let done = reset.as_deref().map(|reset| reset_to(group, reset));
                    (Reply::GroupReset(reset), done)
                })
            }
        };
        let closed = links.shutdown().await;
        let applied = applied?;
        closed?;
        Ok(applied)
    }
}

/// Where `group` goes on, for the log.
fn reset_to(group: &Group, reset: &[(u32, Offset)]) -> String {
    let offsets = reset.iter().take(LOGGED);
    let offsets = offsets.map(|(partition, offset)| format!("{partition}:{offset}"));
    let more = if reset.len() > LOGGED { ", ..." } else { "" };
    let offsets = offsets.collect::<Vec<_>>().join(", ");
    format!("reset consumer group {group} to offsets {offsets}{more}")
}
