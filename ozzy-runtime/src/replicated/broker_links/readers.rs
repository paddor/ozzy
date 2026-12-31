//! Shared PEER reader inboxes. Slow subscriptions cannot stop another link user.

use super::{
    Arc, BTreeMap, BrokerLinkError, BrokerLinks, BrokerLinksConfig, Bytes, LinkSessionId, NodeId,
    Semaphore, StateSignal, driver, handshake,
};
use crate::transport::Frames;
use omq_tokio::Message;
use ozzy_proto::nack::code;
use ozzy_proto::{EnvelopeLimits, Opcode, Packet, SubscriptionId, reader};
use std::cell::{Cell, RefCell};

mod admission;
mod inbox;
mod publishers;
pub(super) use admission::Admission;
pub(super) use inbox::Sent;
pub(in crate::replicated) use inbox::{Inbox, Input};
use inbox::{Lane, Lanes};
use publishers::Publishers;

/// Aggregate SDK reader admission, including unread transport frames.
#[derive(Clone, Copy, Debug)]
pub struct ReaderLinkLimits {
    /// Maximum partition subscriptions across all topic readers.
    pub subscriptions: usize,
    /// Reserved inbox, decode, and control-completion storage across subscriptions.
    pub bytes: usize,
    /// Frames per partition before replay resumes from delivered progress.
    pub queue_messages: usize,
}

impl ReaderLinkLimits {
    /// Largest accepted `subscriptions`.
    pub const MAX_SUBSCRIPTIONS: usize = 65536;

    /// Storage for every declared subscription, decode buffer, retained frame
    /// alias, and each broker publication queue. Independent of `self.bytes`.
    /// Invalid counts or arithmetic overflow return `None`.
    pub fn reservation_bytes(
        &self,
        receive: ozzy_proto::data::DataLimits,
        brokers: usize,
    ) -> Option<usize> {
        let (charge, transport) = self.costs(receive, brokers)?;
        charge
            .checked_mul(self.subscriptions)?
            .checked_add(transport)
    }

    fn costs(
        &self,
        receive: ozzy_proto::data::DataLimits,
        brokers: usize,
    ) -> Option<(usize, usize)> {
        if !(1..=Self::MAX_SUBSCRIPTIONS).contains(&self.subscriptions)
            || !(1..=64).contains(&self.queue_messages)
            || !matches!(brokers, 1 | 3)
        {
            return None;
        }
        let message = crate::transport::message_size_limit(receive.envelope)?;
        let decode = receive.envelope.max_payload_bytes.checked_mul(2)?;
        let charge = receive
            .max_record_bytes
            .checked_mul(receive.max_records)?
            .checked_add(message)?
            .checked_add(4096)?
            .checked_add(receive.max_parts.checked_mul(256)?)?
            .checked_add(decode)?
            .checked_mul(frame_slots(self.queue_messages))?
            .checked_add(decode)?
            .checked_add(receive.envelope.max_metadata_bytes.checked_add(256)?)?
            .checked_add(std::mem::size_of::<Result<driver::Reply, BrokerLinkError>>())?
            .checked_add(32768 + 2 * self.queue_messages * size_of::<Message>())?;
        let transport = message
            .checked_add(4096)?
            .checked_mul(self.queue_messages)?
            .checked_mul(brokers)?;
        Some((charge, transport))
    }
}

/// A new inbox for the driver to install. Until then it holds the inbox,
/// and with it a reader slot, so a lane with a place per slot never fills.
#[derive(Debug)]
pub(super) struct Registration {
    inbox: Arc<Inbox>,
    lanes: Lanes,
    prefix: Bytes,
}

/// Reader state of the SDK thread: its ends of the inboxes, for replay by
/// subscription and for publications by the prefix they wait for, and each broker's PUB endpoint. The
/// driver shares it with its SUB drivers on that thread.
#[derive(Debug)]
pub(super) struct Registry {
    replay: RefCell<BTreeMap<SubscriptionId, Lane>>,
    live: RefCell<BTreeMap<Bytes, BTreeMap<SubscriptionId, Lane>>>,
    /// Inboxes with publications that their cursors have not heard of.
    published: RefCell<Vec<Arc<Inbox>>>,
    endpoints: Publishers,
    /// Subscriptions a broker accepted, whose live topic its reader PUB now
    /// admits from this SDK. A replay cancellation keeps them.
    accepted: RefCell<BTreeMap<SubscriptionId, Accepted>>,
    /// Renewing acceptances so far; each renews its SUB's SUBSCRIBE.
    acceptances: Cell<u64>,
    changed: Arc<StateSignal>,
    pub(super) interests: Arc<StateSignal>,
}

/// A broker accepted one subscription: its SUB may now subscribe to `topic`.
#[derive(Debug)]
struct Accepted {
    broker: NodeId,
    topic: Bytes,
    token: u64,
}

impl Registry {
    pub(super) fn new(config: &BrokerLinksConfig, admission: &Admission) -> Self {
        Self {
            replay: RefCell::new(BTreeMap::new()),
            live: RefCell::new(BTreeMap::new()),
            published: RefCell::new(Vec::new()),
            endpoints: Publishers::new(config),
            accepted: RefCell::new(BTreeMap::new()),
            acceptances: Cell::new(0),
            changed: admission.freed.changed.clone(),
            interests: admission.interests.clone(),
        }
    }

    /// Pass replay to a new inbox, and fan publications under its prefix out
    /// to it. Its cursor subscribes after this, so records always find it.
    pub(super) fn register(&self, registration: Registration) {
        let Registration {
            inbox,
            lanes,
            prefix,
        } = registration;
        let mut replay = self.replay.borrow_mut();
        replay.retain(|_, lane| lane.is_open());
        replay.insert(inbox.id, lanes.replay);
        let mut live = self.live.borrow_mut();
        live.retain(|_, lanes| {
            lanes.retain(|_, lane| lane.is_open());
            !lanes.is_empty()
        });
        live.entry(prefix).or_default().insert(inbox.id, lanes.live);
        drop((replay, live));
        inbox.install();
        self.interests.notify_changed();
    }

    pub(super) fn topic(
        &self,
        topic: &crate::topic_metadata::TopicMetadata,
    ) -> Result<(), BrokerLinkError> {
        self.endpoints.install(topic.brokers())?;
        self.interests.notify_changed();
        Ok(())
    }

    pub(super) fn endpoint(&self, node: NodeId) -> Option<omq_tokio::Endpoint> {
        self.endpoints.get(node)
    }

    #[cfg(test)]
    pub(super) fn prefixes(&self) -> std::collections::BTreeSet<Bytes> {
        self.live
            .borrow()
            .iter()
            .filter(|(_, lanes)| lanes.values().any(Lane::is_open))
            .map(|(prefix, _)| prefix.clone())
            .collect()
    }

    /// The live topics `broker` accepted a subscription to, each with its
    /// newest acceptance. That broker's SUB subscribes to exactly these.
    pub(super) fn admitted(&self, broker: NodeId) -> BTreeMap<Bytes, u64> {
        let replay = self.replay.borrow();
        let mut admitted = BTreeMap::new();
        for (id, accepted) in self.accepted.borrow().iter() {
            if accepted.broker == broker && replay.get(id).is_some_and(Lane::is_open) {
                let token = admitted.entry(accepted.topic.clone()).or_insert(0);
                *token = accepted.token.max(*token);
            }
        }
        admitted
    }

    /// Pass a publication to its readers. They hear of it from
    /// [`Self::announce`], after everything else that is ready: a wake for
    /// each one costs more than the publication.
    pub(super) fn publication(&self, broker: NodeId, message: &Message, limits: EnvelopeLimits) {
        let Some((_, frames)) = message.routed_packet() else {
            return;
        };
        let Ok(packet) = ozzy_proto::decode_packet(&frames, limits) else {
            return;
        };
        if packet.envelope.sender != broker
            || packet.envelope.session.is_some()
            || packet.envelope.request_id.is_some()
        {
            return;
        }
        let Ok(source) = reader::route_publication(packet, limits) else {
            return;
        };
        let prefix = reader::publication_topic(source);
        if message.part_slice(0) != Some(prefix.as_slice()) {
            return;
        }
        let mut live = self.live.borrow_mut();
        if let Some(lanes) = live.get_mut(prefix.as_slice()) {
            let mut published = self.published.borrow_mut();
            published.extend(lanes.values_mut().filter_map(|lane| lane.publish(message)));
        }
    }

    /// Tell the readers of the publications since the last call.
    pub(super) fn announce(&self) {
        Inbox::announce(&mut self.published.borrow_mut());
    }

    /// Install the selection of a SUBSCRIBE just sent, unless its inbox is
    /// gone.
    pub(super) fn select(&self, sent: Sent, subscribe: &reader::Subscribe) {
        let replay = self.replay.borrow();
        let Some(inbox) = (replay.get(&subscribe.subscription.id)).and_then(Lane::inbox) else {
            return;
        };
        inbox.select(
            sent,
            reader::Subscribed {
                resolved_offset: 0,
                confirmed_end: 0,
                subscription: subscribe.subscription,
                source: subscribe.source,
            },
        );
    }

    /// An UNSUBSCRIBE was just sent: later frames of that generation are
    /// dropped here, and a source paused on its full inbox can resume. Only
    /// a cancellation of the whole subscription leaves its live topic.
    pub(super) fn unselect(&self, unsubscribe: &reader::Unsubscribe) {
        let subscription = unsubscribe.selected.subscription;
        let replay = self.replay.borrow();
        if let Some(inbox) = replay.get(&subscription.id).and_then(Lane::inbox)
            && inbox.unselect(subscription)
        {
            self.changed.notify_changed();
        }
        if unsubscribe.cancel == reader::Cancel::Subscription
            && self
                .accepted
                .borrow_mut()
                .remove(&subscription.id)
                .is_some()
        {
            self.interests.notify_changed();
        }
    }

    /// Frames from `broker` may be lost: every reader that replays from it
    /// subscribes again from its position.
    pub(super) fn end_replays(&self, broker: NodeId) {
        for inbox in self.replay.borrow().values().filter_map(Lane::inbox) {
            if inbox.replays(broker) {
                inbox.end_replay();
            }
        }
        self.changed.notify_changed();
    }

    /// Whether a reader other than `full` replays from `broker` and has
    /// nothing queued.
    pub(super) fn others_wait(&self, broker: NodeId, full: SubscriptionId) -> bool {
        (self.replay.borrow().iter())
            .filter(|(id, lane)| **id != full && lane.is_empty())
            .filter_map(|(_, lane)| lane.inbox())
            .any(|inbox| inbox.replays(broker))
    }

    pub(super) fn receive(
        &self,
        broker: NodeId,
        message: &Message,
        packet: Packet<'_>,
        limits: EnvelopeLimits,
    ) -> Result<(), Arc<Inbox>> {
        let mut lanes = self.replay.borrow_mut();
        let target = if packet.envelope.opcode == Opcode::Records {
            reader::route_subscription(packet, limits)
                .ok()
                .and_then(|(subscription, source)| {
                    let lane = lanes.get_mut(&subscription.id)?;
                    let inbox = lane.inbox()?;
                    inbox
                        .matches_records(broker, packet.envelope.session, subscription, source)
                        .then_some((lane, inbox))
                })
        } else {
            lanes.values_mut().find_map(|lane| {
                let inbox = lane.inbox()?;
                inbox
                    .matches_request(broker, packet.envelope.session, packet.envelope.request_id)
                    .then_some((lane, inbox))
            })
        };
        if let Some((lane, inbox)) = target {
            if packet.envelope.opcode == Opcode::Nack {
                inbox.reject(message);
            } else if !lane.push(message) {
                return Err(inbox);
            }
        }
        Ok(())
    }

    /// `broker` accepted `selected`. Its reader PUB published the grant before
    /// replying, so a SUBSCRIBE to the live topic sent now is admitted. One
    /// already sent stays admitted while the subscription kept its grant, so
    /// only a `renew` acceptance, or one for another broker or topic,
    /// renews it.
    pub(super) fn accept(&self, broker: NodeId, selected: &reader::Subscribed, renew: bool) {
        let topic = reader::publication_topic(selected.source);
        let replay = self.replay.borrow();
        let mut accepted = self.accepted.borrow_mut();
        accepted.retain(|id, _| replay.get(id).is_some_and(Lane::is_open));
        let id = selected.subscription.id;
        let kept = (accepted.get(&id))
            .filter(|old| !renew && old.broker == broker && *old.topic == topic)
            .map(|old| old.token);
        let token = kept.unwrap_or_else(|| {
            let token = self.acceptances.get() + 1;
            self.acceptances.set(token);
            token
        });
        accepted.insert(
            id,
            Accepted {
                broker,
                topic: Bytes::copy_from_slice(&topic),
                token,
            },
        );
        drop((accepted, replay));
        self.interests.notify_changed();
    }
}

fn frame_slots(queue: usize) -> usize {
    2 * queue + 5
}

#[cfg(test)]
mod tests;
impl BrokerLinks {
    #[cfg(test)]
    pub(crate) async fn inject_reader_publication(&self, broker: NodeId, message: &Message) {
        let (reply, received) = tokio::sync::oneshot::channel();
        let publication = driver::Registration::Publication {
            broker,
            message: message.clone(),
            reply,
        };
        if self.0.registrations.send(publication).await.is_ok() {
            let _ = received.await;
        }
    }
    pub(in crate::replicated) fn reader_inbox(
        &self,
        prefix: Bytes,
        changed: Arc<StateSignal>,
    ) -> Result<Input, BrokerLinkError> {
        // Request IDs never repeat, so neither do subscription IDs.
        let id = SubscriptionId::from_bytes(*self.next_request()?.as_bytes());
        let (input, lanes) = self.0.shared.readers.inbox(id, changed)?;
        // The lane has a place for every slot: only a stopped driver refuses.
        self.0
            .inboxes
            .try_send(Registration {
                inbox: input.inbox.clone(),
                lanes,
                prefix,
            })
            .map_err(|_| self.closed_error())?;
        Ok(input)
    }
    /// Whether a reader that holds `held` slots gets another one only later.
    pub(in crate::replicated) fn reader_slot_later(&self, held: usize) -> bool {
        self.0.shared.readers.later(held)
    }
    /// Wait until a reader slot is free. Another reader may still take it.
    pub(in crate::replicated) async fn reader_slot_free(&self) {
        self.0.shared.readers.free().await;
    }
    pub(in crate::replicated) fn reader_parameters(&self) -> handshake::Parameters {
        self.0.config.parameters
    }
    #[inline]
    pub(in crate::replicated) fn reader_generation(&self) -> u64 {
        self.0.shared.readers.freed.changed.generation()
    }
    pub(in crate::replicated) async fn reader_changed_after(&self, seen: u64) {
        let changed = &self.0.shared.readers.freed.changed;
        changed.changed_after(seen).await;
    }
    /// Wait for inbox capacity; check it again after this.
    pub(in crate::replicated) fn want_reader_capacity(&self) {
        self.0.shared.readers.freed.want();
    }
    /// Subscribe an inbox, which takes the records once the request is sent.
    /// A `renew` acceptance renews the SUB's SUBSCRIBE to the live topic.
    pub(in crate::replicated) async fn subscribe(
        &self,
        broker: NodeId,
        subscribe: reader::Subscribe,
        renew: bool,
    ) -> Result<reader::Subscribed, BrokerLinkError> {
        let body = driver::Body::Subscribe { subscribe, renew };
        match self.request(broker, body).await? {
            driver::Reply::Subscribed(selected) => Ok(selected),
            _ => Err(BrokerLinkError::Response),
        }
    }
    pub(in crate::replicated) async fn reader_ack(
        &self,
        broker: NodeId,
        ack: reader::Ack,
    ) -> Result<(), BrokerLinkError> {
        let message = self
            .request_reader_control(broker, driver::Body::Ack(ack))
            .await?;
        let packet = driver::packet(&message, broker, self.0.config.parameters.receive.envelope)?;
        if reader::decode_ack(packet, self.0.config.parameters.receive.envelope)? != ack {
            return Err(BrokerLinkError::Response);
        }
        Ok(())
    }

    async fn request_reader_control(
        &self,
        broker: NodeId,
        body: driver::Body,
    ) -> Result<Message, BrokerLinkError> {
        let deadline = self.request_deadline();
        loop {
            match self.request_until(broker, body.clone(), deadline).await {
                Err(BrokerLinkError::Rejected {
                    retry: ozzy_proto::nack::RetryClass::AfterBackoff,
                    ..
                }) if self.clock().now() < deadline => {
                    self.clock()
                        .until(
                            self.clock()
                                .now()
                                .saturating_add(self.0.config.retry_interval)
                                .min(deadline),
                        )
                        .await;
                }
                result => return result.and_then(driver::Reply::message),
            }
        }
    }
    pub(in crate::replicated) async fn unsubscribe(
        &self,
        broker: NodeId,
        session: LinkSessionId,
        unsubscribe: reader::Unsubscribe,
    ) -> Result<(), BrokerLinkError> {
        let deadline = self.request_deadline();
        let reply = loop {
            match self
                .request_until(
                    broker,
                    driver::Body::Unsubscribe {
                        session,
                        unsubscribe,
                    },
                    deadline,
                )
                .await
            {
                Ok(reply) => break reply,
                Err(BrokerLinkError::Rejected {
                    retry: ozzy_proto::nack::RetryClass::AfterBackoff,
                    ..
                }) if self.0.config.clock.now() < deadline => {
                    self.0
                        .shared
                        .clock
                        .until(
                            self.0
                                .config
                                .clock
                                .now()
                                .saturating_add(self.0.config.retry_interval)
                                .min(deadline),
                        )
                        .await;
                }
                // Old link/scope subscriptions are fenced by the broker owner,
                // and those of a partition it no longer has are gone.
                Err(
                    BrokerLinkError::Session
                    | BrokerLinkError::Rejected {
                        code: code::STALE_AUTHORITY | code::NOT_ADMITTED | code::UNKNOWN_TOPIC,
                        ..
                    },
                ) => {
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        };
        match reply {
            driver::Reply::Unsubscribed => Ok(()),
            _ => Err(BrokerLinkError::Response),
        }
    }
}
