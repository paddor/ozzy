//! One broker's route watches: register, refresh, and apply the routes they
//! report.

use super::super::{
    BrokerLinkError, BrokerLinksConfig, Established, Shared,
    driver::{self, Lease},
};
use super::{Registry, Rejection, State};
use crate::topic_metadata::WatchedRoute;
use crate::turn::Sweep;
use bytes::Bytes;
use omq_tokio::Message;
use ozzy_proto::{
    Envelope, GroupId, LinkSessionId, NodeId, Opcode, Packet, RequestId, directory, nack,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Semaphore;

mod receive;

const TURN: usize = 32;

/// One partition group's watch at this broker.
struct Entry {
    state: Arc<State>,
    /// What this broker reports of the group, on this watch.
    route: WatchedRoute,
    /// Whether `session` ended, which hides the route.
    ended: bool,
    session: LinkSessionId,
    /// Names the watch in every snapshot request and broker notice.
    watch: RequestId,
    /// The interest revision that the last snapshot answered, 0 before one.
    revision: u64,
    /// Ask no earlier than this. Zero, or the group's entry in `timers`.
    retry_at: Duration,
    /// The interest revision the broker refused for good. Only a newer one or
    /// a new session asks again.
    rejected: Option<u64>,
}

impl Entry {
    /// Publish the group's route from `broker` to callers.
    fn publish(&self, broker: NodeId, group: GroupId) {
        let route = self.route.observed().filter(|_| !self.ended);
        self.state.publish_route(group, broker, self.session, route);
    }

    /// Apply `update` to the group's route, then publish it.
    fn update<R>(
        &mut self,
        broker: NodeId,
        group: GroupId,
        update: impl FnOnce(&mut WatchedRoute) -> R,
    ) -> R {
        let result = update(&mut self.route);
        self.publish(broker, group);
        result
    }
}

/// The outstanding snapshot request. Its deadline also covers the time until
/// the socket takes it.
struct Pending {
    group: GroupId,
    request: RequestId,
    revision: u64,
    deadline: Duration,
    frame: Message,
    sent: bool,
}

/// A group whose routes to request, at the routing revision they answer.
#[derive(Clone, Copy)]
struct Snapshot {
    group: GroupId,
    revision: u64,
}

/// One bounded watcher beside an existing broker socket owner. There is one
/// outstanding snapshot per broker and two owned frame slots through release.
pub(in crate::replicated::broker_links) struct Watcher {
    shared: Arc<Shared>,
    remote: NodeId,
    entries: BTreeMap<GroupId, Entry>,
    /// The group of each entry, by its `watch`.
    ids: BTreeMap<RequestId, GroupId>,
    pending: Option<Pending>,
    /// Frame slots. The transport may hold a frame past its reply.
    frames: Arc<Semaphore>,
    metadata: Vec<u8>,
    timeout: Duration,
    retry: Duration,
    /// Generation of the shared interests that last restarted the scan.
    generation: u64,
    /// The pass over the registered groups that looks for watches to send.
    scan: Sweep<GroupId>,
    /// The scan stopped at a group because no frame slot was free.
    capacity_wait: bool,
    /// Each entry's `retry_at` that is not zero.
    timers: BTreeSet<(Duration, GroupId)>,
    limits: ozzy_proto::EnvelopeLimits,
    /// The pass over the watches that drops forgotten ones.
    cleanup: Sweep<GroupId>,
}

impl Watcher {
    pub(in crate::replicated::broker_links) fn new(
        shared: Arc<Shared>,
        remote: NodeId,
        config: &BrokerLinksConfig,
    ) -> Self {
        Self {
            shared,
            remote,
            entries: BTreeMap::new(),
            ids: BTreeMap::new(),
            pending: None,
            frames: Arc::new(Semaphore::new(if config.routing_bytes == 0 {
                0
            } else {
                2
            })),
            metadata: Vec::with_capacity(if config.routing_bytes == 0 { 0 } else { 64 }),
            timeout: config.request_timeout,
            retry: config.retry_interval,
            generation: 0,
            scan: Sweep::new(0),
            capacity_wait: false,
            timers: BTreeSet::new(),
            limits: config.parameters.receive.envelope,
            cleanup: Sweep::new(0),
        }
    }

    /// Visit every group again, from the turn cursor.
    fn rescan(&mut self) {
        self.scan.restart(usize::MAX);
    }

    /// The session ended: drop the outstanding request, and go over every
    /// watch to hide its route and every group to watch it again.
    pub(in crate::replicated::broker_links) fn fence(&mut self) {
        self.pending = None;
        self.capacity_wait = false;
        self.cleanup = Sweep::new(self.entries.len());
        self.rescan();
    }

    /// One bounded turn over the `routing` groups to watch on the live `link`.
    pub(in crate::replicated::broker_links) fn progress(
        &mut self,
        now: Duration,
        link: Option<Established>,
        routing: &Registry,
    ) -> Result<bool, BrokerLinkError> {
        self.prune(link.map(|link| link.session), routing);
        let routes = self.progress_routes(now, link, routing)?;
        Ok(routes || !self.cleanup.done())
    }

    /// Drop the watches of forgotten topics, and hide the routes of watches
    /// bound to a session other than `current`.
    fn prune(&mut self, current: Option<LinkSessionId>, routing: &Registry) {
        for _ in 0..TURN {
            let Some(group) = self.cleanup.next(&self.entries).map(|(&group, _)| group) else {
                break;
            };
            let Some(entry) = self.entries.get_mut(&group) else {
                break;
            };
            let registered = routing.groups.get(&group);
            if !registered.is_some_and(|state| state.same_topic(&entry.state)) {
                let (watch, retry_at) = (entry.watch, entry.retry_at);
                self.entries.remove(&group);
                self.ids.remove(&watch);
                self.timers.remove(&(retry_at, group));
                // A topic registered again under its ID gets its own watch.
                self.rescan();
                continue;
            }
            if current != Some(entry.session) && !entry.ended {
                entry.ended = true;
                entry.publish(self.remote, group);
            }
        }
    }

    fn progress_routes(
        &mut self,
        now: Duration,
        link: Option<Established>,
        routing: &Registry,
    ) -> Result<bool, BrokerLinkError> {
        // New interest or freed capacity restarts the scan; so do a fenced
        // session, due timers, and broker notices. A forgotten topic changes
        // the interests too, and its watches go in a cleanup pass.
        let generation = self.shared.interests.generation();
        if self.generation != generation {
            self.cleanup.restart(self.entries.len());
        }
        if self.generation != generation
            || self.capacity_wait && self.frames.available_permits() != 0
        {
            self.generation = generation;
            self.rescan();
            self.capacity_wait = false;
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| pending.deadline <= now)
        {
            self.retry_pending(now);
        }
        self.expire_timers(now);
        let Some(link) = link else {
            return Ok(false);
        };
        if self.pending.is_some() {
            return Ok(false);
        }
        // A rescan visits each group once.
        self.scan.limit(routing.groups.len());
        for _ in 0..TURN {
            let Some((&group, state)) = self.scan.next(&routing.groups) else {
                break;
            };
            if state.topic.broker(self.remote).is_none() {
                continue;
            }
            let snapshot = Snapshot {
                group,
                revision: state.revision(group),
            };
            if snapshot.revision == 0 || !self.wants(snapshot, link.session, now) {
                continue;
            }
            let Ok(permit) = self.frames.clone().try_acquire_owned() else {
                self.capacity_wait = true;
                self.scan.refund();
                break;
            };
            self.bind(group, state, link.session)?;
            let lease = Arc::new(Lease { _permit: permit });
            self.prepare(snapshot, link, now, &lease)?;
            return Ok(false);
        }
        Ok(!self.scan.done() && !self.capacity_wait)
    }

    /// Clear the retry time of each group whose timer is due by `now`, a
    /// bounded turn at a time.
    fn expire_timers(&mut self, now: Duration) {
        for _ in 0..TURN {
            let Some(&(deadline, group)) = self.timers.first() else {
                break;
            };
            if deadline > now {
                break;
            }
            self.timers.pop_first();
            if let Some(entry) = self.entries.get_mut(&group) {
                entry.retry_at = Duration::ZERO;
            }
            self.rescan();
        }
    }

    /// Whether `snapshot` needs a request on the live `session`: the group
    /// has no entry on it, or its retry is due, the broker did not reject
    /// this revision, and the revision or its routes are stale.
    fn wants(&self, snapshot: Snapshot, session: LinkSessionId, now: Duration) -> bool {
        self.entries.get(&snapshot.group).is_none_or(|entry| {
            entry.session != session
                || entry.retry_at <= now
                    && entry.rejected != Some(snapshot.revision)
                    && (entry.revision != snapshot.revision || entry.route.needs_snapshot())
        })
    }

    /// Replace the entry of `group` unless it already watches on `session`.
    fn bind(
        &mut self,
        group: GroupId,
        state: &Arc<State>,
        session: LinkSessionId,
    ) -> Result<(), BrokerLinkError> {
        if self
            .entries
            .get(&group)
            .is_some_and(|entry| entry.session == session && entry.state.same_topic(state))
        {
            return Ok(());
        }
        if let Some(old) = self.entries.remove(&group) {
            self.ids.remove(&old.watch);
            self.timers.remove(&(old.retry_at, group));
        }
        let watch = self.shared.next_request()?;
        let entry = Entry {
            state: state.clone(),
            route: WatchedRoute::new(state.topic.clone(), group),
            ended: false,
            session,
            watch,
            revision: 0,
            retry_at: Duration::ZERO,
            rejected: None,
        };
        entry.publish(self.remote, group);
        self.ids.insert(watch, group);
        self.entries.insert(group, entry);
        Ok(())
    }

    /// Frame the snapshot request of the bound entry on the live `link`.
    fn prepare(
        &mut self,
        snapshot: Snapshot,
        link: Established,
        now: Duration,
        lease: &Arc<Lease>,
    ) -> Result<(), BrokerLinkError> {
        let group = snapshot.group;
        let entry = &self.entries[&group];
        let request = self.shared.next_request()?;
        let header = directory::encode_request(
            Envelope {
                opcode: Opcode::StateSnapshotRequest,
                response: false,
                request_id: Some(request),
                sender: self.shared.local,
                session: Some(link.session),
            },
            &directory::SnapshotRequest {
                watch: entry.watch,
                groups: vec![group],
            },
            &mut self.metadata,
            link.send.envelope,
            directory::Limits::default(),
        )?;
        self.pending = Some(Pending {
            group,
            request,
            revision: snapshot.revision,
            deadline: now.saturating_add(self.timeout),
            frame: driver::track(
                &crate::native_frames::message(
                    self.remote.as_bytes(),
                    header,
                    &self.metadata,
                    Bytes::new(),
                ),
                lease,
                false,
            ),
            sent: false,
        });
        Ok(())
    }

    pub(in crate::replicated::broker_links) fn frame(&self) -> Option<&Message> {
        self.pending
            .as_ref()
            .filter(|pending| !pending.sent)
            .map(|pending| &pending.frame)
    }

    /// Mark the frame last returned by [`Self::frame`] as sent.
    pub(in crate::replicated::broker_links) fn sent(&mut self) {
        if let Some(pending) = &mut self.pending {
            pending.sent = true;
        }
    }

    pub(in crate::replicated::broker_links) fn deadline(&self) -> Option<Duration> {
        self.pending
            .iter()
            .map(|pending| pending.deadline)
            .chain(self.timers.first().map(|&(deadline, _)| deadline))
            .min()
    }

    pub(in crate::replicated::broker_links) async fn capacity_ready(&self) {
        if self.capacity_wait {
            let _ = self.frames.acquire().await;
        } else {
            std::future::pending::<()>().await;
        }
    }

    /// Give up the outstanding request, and ask for the same group again after
    /// the retry interval.
    fn retry_pending(&mut self, now: Duration) {
        if let Some(pending) = self.pending.take()
            && let Some(entry) = self.entries.get_mut(&pending.group)
        {
            entry.update(self.remote, pending.group, WatchedRoute::resync);
            self.timers.remove(&(entry.retry_at, pending.group));
            entry.retry_at = now.saturating_add(self.retry);
            self.timers.insert((entry.retry_at, pending.group));
        }
        self.rescan();
    }
}
