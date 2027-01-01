use super::super::broker_links::{OwnerClock, readers::Input};
use super::{
    BrokerLinkError, BrokerLinks, Bytes, Context, Duration, Offset, Poll, RouteGeneration,
    TopicReaderError, TopicRecord, TopicRoutes,
};
use omq_tokio::Message;
use ozzy_core::live::{LiveCursor, Publication, Replayed};
use ozzy_proto::data::{OwnedRecordIter, OwnedRecords};
use ozzy_proto::{LinkSessionId, NodeId, directory::RouteState, reader};
use std::{cell::Cell, future::Future, pin::Pin};

mod batch;
mod delivery;
mod subscription;

/// The route generation a reader poll captured before visiting any cursor,
/// and the owner clock time of this visit.
#[derive(Clone, Copy)]
pub(super) struct Observed<'a> {
    pub(super) routes: RouteGeneration,
    pub(super) now: &'a VisitTime<'a>,
}

/// Owner clock time of one reader poll, read on first use. A poll visits
/// many quiet cursors between records; they share one clock read, and a
/// quiet cursor without a timer reads none.
pub(super) struct VisitTime<'a> {
    clock: &'a OwnerClock,
    now: Cell<Option<Duration>>,
}

impl<'a> VisitTime<'a> {
    pub(super) fn new(clock: &'a OwnerClock) -> Self {
        Self {
            clock,
            now: Cell::new(None),
        }
    }

    fn get(&self) -> Duration {
        if let Some(now) = self.now.get() {
            return now;
        }
        let now = self.clock.now();
        self.now.set(Some(now));
        now
    }
}

type Selected = (NodeId, LinkSessionId, reader::Subscribed);

/// Refresh intervals without a record after which a cursor asks for its route
/// again, although its broker accepted it. Brokers report a new leader on
/// their own, and the old one refuses the next request, so this only covers a
/// report that got lost. At the refresh interval itself, thousands of quiet
/// partitions would keep their broker busy with lookups.
const SETTLED_REFRESHES: u32 = 64;

/// What a cursor last saw of its input and route, by generation.
#[derive(Default)]
struct Seen {
    /// Inbox and route generations of the last full visit. `None` while the
    /// inbox may hold more than that visit took.
    input: Option<(u64, RouteGeneration)>,
    /// Route generation under which buffered records passed the source check.
    verified: Option<RouteGeneration>,
    /// The route read under a generation.
    route: Option<(RouteGeneration, Option<RouteState>)>,
    /// The last leader a route named: its view, the broker, and the link to it.
    leader: Option<(u64, NodeId, Option<LinkSessionId>)>,
}

impl Seen {
    /// Partition `number`'s route. Reading it loads the route view and each
    /// observing broker's link session, once per received frame. Route
    /// publications and link changes bump `generation`, which the reader
    /// captured before this visit, so an unchanged one reuses the last read.
    fn route(
        &mut self,
        routes: &TopicRoutes,
        number: u32,
        generation: RouteGeneration,
    ) -> Result<Option<RouteState>, BrokerLinkError> {
        if let Some((seen, route)) = &self.route
            && *seen == generation
        {
            return Ok(route.clone());
        }
        let route = routes.route(number)?;
        self.route = Some((generation, route.clone()));
        Ok(route)
    }
}

/// What reached the cursor's inbox: its queued replay and publications,
/// plus the opening subscription's first replay input, taken early so
/// stale input behind it cannot hold the capacity it needs.
struct Received {
    input: Input,
    early: Option<Message>,
}

impl Received {
    /// The next replay input of subscription `current`. The inbox drops
    /// every other generation's input.
    fn replay(&mut self, current: Option<reader::Subscription>) -> Option<Message> {
        self.early.take().or_else(|| self.input.pop(current))
    }

    /// Take the opening subscription's first replay input early.
    fn hold(&mut self, current: Option<reader::Subscription>) {
        if self.early.is_none() {
            self.early = self.input.pop(current);
        }
    }

    /// Drop queued replay, including an early frame.
    fn clear(&mut self) {
        self.early = None;
        self.input.clear();
    }
}

/// A SUBSCRIBE that the broker has not answered.
pub(super) struct Opening {
    broker: NodeId,
    session: LinkSessionId,
    subscription: reader::Subscription,
    source: reader::Source,
    request: Pin<Box<dyn Future<Output = Result<Selected, BrokerLinkError>> + Send>>,
}
pub(super) type Returning = Pin<Box<dyn Future<Output = Result<(), BrokerLinkError>> + Send>>;

/// One partition of a topic reader: it finds the leader, replays from it until
/// it has caught up, and follows its publications from then on. A publication
/// that got lost makes it replay again.
pub(super) struct Cursor {
    pub number: u32,
    /// The offset of the next record for the caller.
    pub next: u64,
    /// Where to start, until a broker has resolved it. Every later
    /// subscription starts at `next`.
    selector: Option<reader::Start>,
    received: Received,
    /// The replay that runs. `None` while live delivery needs none.
    selected: Option<Selected>,
    /// The newest accepted subscription. It outlives its replay: the broker
    /// publishes the live topic to this client because of it.
    accepted: Option<Selected>,
    opening: Option<Opening>,
    /// The cancellation of a replay that live delivery took over from. No
    /// other replay opens before it is answered.
    canceling: Option<Returning>,
    pub(super) staged: Staged,
    refresh: Duration,
    /// When to look at the route again, and to subscribe if a replay is
    /// needed and none runs.
    due: Duration,
    /// Decides which offsets come from replay and which from publications.
    live: LiveCursor,
    /// The SUB may have lost the live topic, after a reset or quiet live
    /// delivery: the next acceptance renews its SUBSCRIBE.
    renew: bool,
    seen: Seen,
    /// The last visit left something the next one can take or start.
    more: bool,
}

/// Records between the inbox and the caller: the batch being delivered, a
/// live frame held behind a gap, and the batch that frame becomes once the
/// gap is replayed. Also counts where delivered records came from.
#[derive(Default)]
pub(super) struct Staged {
    pending: Option<OwnedRecordIter>,
    /// The pending batch came from live delivery.
    pending_live: bool,
    held: Option<OwnedRecords>,
    ready: Option<OwnedRecordIter>,
    pub(super) live_records: u64,
    pub(super) replayed_records: u64,
    pub(super) live_gaps: u64,
}

impl Staged {
    /// Drop every staged record; the counts stay.
    fn clear(&mut self) {
        self.pending = None;
        self.held = None;
        self.ready = None;
    }
}

impl Cursor {
    pub(super) fn new(
        links: &BrokerLinks,
        partition: &ozzy_proto::directory::TopicPartition,
        start: reader::Start,
        refresh: Duration,
        input: &std::sync::Arc<crate::signal::StateSignal>,
    ) -> Result<Self, BrokerLinkError> {
        let from = match start {
            reader::Start::Offset(offset) => offset,
            _ => 0,
        };
        let mut prefix = [0; 32];
        prefix[..16].copy_from_slice(partition.group.as_bytes());
        prefix[16..].copy_from_slice(partition.incarnation.as_bytes());
        Ok(Self {
            number: partition.number,
            next: from,
            selector: Some(start),
            received: Received {
                input: links.reader_inbox(Bytes::copy_from_slice(&prefix), input.clone())?,
                early: None,
            },
            selected: None,
            accepted: None,
            opening: None,
            canceling: None,
            staged: Staged::default(),
            refresh,
            due: Duration::ZERO,
            live: LiveCursor::new(from, refresh),
            renew: true,
            seen: Seen::default(),
            more: false,
        })
    }

    /// Where the accepted subscription began and the confirmed end known
    /// since: the broker's at acceptance, or what was received after.
    pub(super) fn position(&self) -> Option<super::PartitionPosition> {
        let (_, _, accepted) = self.accepted?;
        let end = accepted.confirmed_end.max(self.live.next()).max(self.next);
        Some(super::PartitionPosition {
            start: ozzy_proto::Offset::new(accepted.resolved_offset),
            end: ozzy_proto::Offset::new(end),
        })
    }

    pub(super) fn deadline(&self) -> Option<Duration> {
        if self.waiting_for_capacity() {
            return None;
        }
        Some(self.live.deadline().map_or(self.due, |at| at.min(self.due)))
    }

    /// Whether the last visit left something for another one right away. The
    /// reader makes that visit before it waits: nothing else asks for it.
    pub(super) fn takes_more(&mut self) -> bool {
        std::mem::take(&mut self.more)
    }

    pub(super) fn waiting_for_capacity(&self) -> bool {
        // Application payload aliases retain frame backing. Sleep without a
        // timer or repeated subscriptions until their release signals capacity.
        self.live.replay().is_some()
            && self.selected.is_none()
            && self.opening.is_none()
            && !self.received.input.can_subscribe()
    }

    fn waiting_for_input(&self, input: (u64, RouteGeneration), now: &VisitTime<'_>) -> bool {
        // A quiet partition cannot gain records or a new source
        // without input, a pending future, or its existing repair timer.
        // Buffered records and observer futures remain independently runnable.
        self.seen.input == Some(input)
            && self.staged.pending.is_none()
            && self.staged.ready.is_none()
            && self.opening.is_none()
            && self.canceling.is_none()
            && self.deadline().is_none_or(|deadline| now.get() < deadline)
    }

    /// What this visit may see: the cursor's own input and the routes. Read
    /// before the visit looks at any of it.
    fn generations(&self, observed: Observed<'_>) -> (u64, RouteGeneration) {
        (self.received.input.inbox.generation(), observed.routes)
    }

    /// Have the release of a frame wake the reader if this cursor waits for
    /// one. Look at the cursor again after this.
    pub(super) fn want_capacity(&self) -> bool {
        let waits = self.waiting_for_capacity();
        if waits {
            self.received.input.want_capacity();
        }
        waits
    }

    /// The next record, or what can be done without one: follow the route, open
    /// or cancel a replay, and take one input. A pending cursor needs another
    /// visit when its inbox or a route changes, `cx` wakes, or
    /// [`Self::deadline`] comes, and at once if [`Self::takes_more`] says so.
    pub(super) fn poll(
        &mut self,
        routes: &TopicRoutes,
        observed: Observed<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<TopicRecord, TopicReaderError>> {
        let (links, input) = (routes.links(), self.generations(observed));
        // Buffered records already passed the source check. Route and physical
        // session changes invalidate this generation before the next delivery.
        // This per-record path reads no clock.
        if self.staged.pending.is_some()
            && self.seen.verified == Some(input.1)
            && let Some(record) = self.deliver(routes)?
        {
            return Poll::Ready(Ok(record));
        }
        if self.waiting_for_input(input, observed.now) {
            return Poll::Pending;
        }
        let now = observed.now.get();
        self.seen.verified = None;
        self.seen.input = Some(input);
        let accepted = self.accepted;
        let route = self.seen.route(routes, self.number, input.1)?;
        self.check_source(routes, route.as_ref())?;
        self.follow_leader(links, route.as_ref(), now);
        self.poll_returns(routes, cx)?;
        self.poll_opening(links, routes, now, cx)?;
        if self.selected.is_none() {
            // Without a selection, queued replay is stale, except the first
            // input of an opening subscription, held until it is accepted.
            let current = self.current();
            self.received.hold(current);
        }
        if accepted.is_some() && self.accepted == accepted {
            self.seen.verified = Some(input.1);
        }
        if let Some(record) = self.deliver(routes)? {
            return Poll::Ready(Ok(record));
        }
        self.staged.pending = None;
        self.take_input(links, now)?;
        self.retire(links, routes, cx)?;
        if self.staged.pending.is_none() && self.replay_ended() {
            self.selected = None;
            self.received.clear();
            self.due = now;
        }
        if self.staged.pending.is_none() && self.live.tick(now) {
            // A replay silent short of what its broker accepted lost its
            // final frame. Its new generation replaces it on the broker.
            if self.selected.take().is_some() {
                self.received.clear();
            }
            self.due = now;
            self.renew = true;
        }
        if now >= self.due && !self.waiting_for_capacity() {
            self.open_or_ask(links, routes, route, now)?;
        }
        Poll::Pending
    }

    /// Open the replay that the cursor needs. Ask for the route if it needs
    /// none or cannot open it yet.
    fn open_or_ask(
        &mut self,
        links: &BrokerLinks,
        routes: &TopicRoutes,
        route: Option<RouteState>,
        now: Duration,
    ) -> Result<(), TopicReaderError> {
        let opens = self.live.replay().is_some()
            && self.selected.is_none()
            && self.opening.is_none()
            && self.canceling.is_none();
        if opens {
            self.open(links, routes, route)?;
        }
        if opens && self.opening.is_some() {
            self.more = true;
        } else {
            routes.refresh(self.number)?;
        }
        self.due = now.saturating_add(self.refresh);
        self.heard(now);
        Ok(())
    }

    /// Something was heard from the source, or asked, at `now`. While it serves
    /// the cursor or has yet to answer it, the next look at the route can wait
    /// for long. A replay that has yet to be opened stays due.
    fn heard(&mut self, now: Duration) {
        if self.opening.is_some() || self.selected.is_some() || self.live.replay().is_none() {
            let wait = self.refresh.saturating_mul(SETTLED_REFRESHES);
            self.due = now.saturating_add(wait);
        }
    }

    /// Whether the SDK owner ended this replay: the cursor was not read for a
    /// while, with a full inbox, and others waited behind it, or the connection
    /// it came over is gone.
    fn replay_ended(&self) -> bool {
        self.selected.is_some_and(|(_, _, selected)| {
            !self.received.input.inbox.selects(selected.subscription)
        })
    }

    /// Reset when the accepted or opening source lost its link session, or
    /// `route` names another leader or view.
    fn check_source(
        &mut self,
        routes: &TopicRoutes,
        route: Option<&RouteState>,
    ) -> Result<(), TopicReaderError> {
        let source = self
            .accepted
            .map(|(broker, session, selected)| (broker, session, selected.source))
            .or_else(|| {
                self.opening
                    .as_ref()
                    .map(|opening| (opening.broker, opening.session, opening.source))
            });
        if let Some((broker, session, source)) = source
            && (routes.links().session(broker) != Some(session)
                || route.is_some_and(|route| {
                    route.leader != Some(broker) || source.authority.view != route.view
                }))
        {
            self.reset();
            // Dropping the old observer frees its SDK control slot when the
            // driver runs. Wake it even if retained payloads block a new open.
            routes.refresh(self.number)?;
        }
        Ok(())
    }

    /// A partition that waits for a leader subscribes as soon as a route names
    /// one and there is a link to it, not at its next refresh.
    fn follow_leader(&mut self, links: &BrokerLinks, route: Option<&RouteState>, now: Duration) {
        let leader = route.and_then(|route| {
            let leader = route.leader?;
            Some((route.view, leader, links.session(leader)))
        });
        if leader != self.seen.leader {
            self.seen.leader = leader;
            if leader.is_some() && self.selected.is_none() && self.opening.is_none() {
                self.due = now;
            }
        }
    }

    /// Stage the held live records, else apply one publication and one
    /// replay input.
    fn take_input(&mut self, links: &BrokerLinks, now: Duration) -> Result<(), TopicReaderError> {
        if let Some(ready) = self.staged.ready.take() {
            self.staged.pending = Some(ready);
            self.staged.pending_live = true;
            self.more = true;
            return Ok(());
        }
        if self.accepted.is_some() && !self.live.is_paused() {
            if let Some(message) = self.received.input.publication() {
                self.seen.input = None;
                self.publication(links, &message, now)?;
                self.more = true;
            } else if self.received.input.lost_publication() {
                self.lost_publication(now);
            }
        }
        if self.staged.pending.is_none()
            && self.live.replay().is_some()
            && self.selected.is_some()
            && let Some(message) = self.received.replay(self.current())
        {
            self.seen.input = None;
            self.replay(links, &message, now)?;
            self.more = true;
        }
        Ok(())
    }

    /// A publication is lost to this reader. Replay brings its records at once,
    /// not after the silence that would follow the last one.
    fn lost_publication(&mut self, now: Duration) {
        if self.live.lost() {
            self.staged.live_gaps += 1;
            self.due = now;
        }
    }

    /// The subscription this cursor selected or is opening.
    fn current(&self) -> Option<reader::Subscription> {
        self.selected
            .map(|(_, _, selected)| selected.subscription)
            .or_else(|| self.opening.as_ref().map(|opening| opening.subscription))
    }

    /// Forget the source with everything received from it, and subscribe again
    /// at `next`. The caller has every record before that.
    fn reset(&mut self) {
        self.seen.verified = None;
        self.opening = None;
        self.canceling = None;
        self.staged.clear();
        self.selected = None;
        self.accepted = None;
        self.received.clear();
        self.live = LiveCursor::new(self.next, self.refresh);
        self.due = Duration::ZERO;
        self.renew = true;
    }
}
