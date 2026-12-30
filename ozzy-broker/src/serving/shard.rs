mod bootstrap;
mod build;
mod give_back;
mod install;
mod leads;
mod leave;
mod logs;
mod partitions;
mod parts;
mod reach;
mod reserve;
mod scheduler;
mod storage_check;
mod upkeep;
mod waves;
use bootstrap::Bootstrap;
use build::build;
use give_back::GiveBack;
use leads::Leads;
use leave::Leave;
use partitions::Partitions;

use super::{
    Attachment, Binding, Bindings, Registration, Standing,
    config::{COORDINATOR_PLANS, Config, WRITER_WINDOW, WRITERS},
    failure,
    outbound::Outbounds,
};
use crate::{JournalConfig, JournalPlan, ShardContext, ShardMemory, StartupError};
use futures::future::OptionFuture;
use ozzy_proto::{
    GroupId, LinkSessionId, NodeId,
    admin::{self, RefusalKind, Reply, Request},
    append::Policy,
};
use ozzy_runtime::{
    dispatch::Class,
    frontend::{self, DataInput, DataLaneLimits, DataReceiver, Kind},
    replica_actor::{
        GroupCoordinator, GroupCoordinatorConfig, HandoverError, NativeArenas, NativeIntake,
        NativeIntakeConfig, NativeReceive, PartitionActors, PartitionStatus, TopicTopology,
    },
};
use std::{
    collections::BTreeMap,
    future::{Future, poll_fn},
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

/// Log handles of the configured partitions, by topic and partition
/// number. The shard hands them over at registration.
type Handles = Vec<(String, u32, ozzy_runtime::log::Log)>;

/// An inbound lane, with an input that its actor could not take yet.
struct Lane {
    incoming: DataReceiver,
    pending: Option<DataInput>,
}

/// The shard's inbound lanes, in the order a turn takes from them.
struct Lanes(Vec<Lane>);

impl Lanes {
    /// Control goes before bulk data, and the other brokers before clients.
    fn new(clients: [DataReceiver; 2], brokers: Option<[DataReceiver; 2]>) -> Self {
        let [mut control, mut data] = [Vec::new(), Vec::new()];
        for [first, second] in brokers.into_iter().chain([clients]) {
            control.push(first);
            data.push(second);
        }
        let lanes = control.into_iter().chain(data).map(|incoming| Lane {
            incoming,
            pending: None,
        });
        Self(lanes.collect())
    }

    /// Whether a turn can take an input. A lane whose last input its actor
    /// could not take yet waits for that one first.
    fn poll_ready(&mut self, cx: &Context<'_>) -> Poll<Result<(), StartupError>> {
        for lane in &mut self.0 {
            if lane.pending.is_none()
                && let Poll::Ready(ready) = lane.incoming.poll_ready(cx)
            {
                return Poll::Ready(ready.map_err(failure));
            }
        }
        Poll::Pending
    }

    /// Whether a partition refused an input that waits here. The later inputs
    /// of its lane wait behind it.
    fn refused(&self) -> bool {
        self.0.iter().any(|lane| lane.pending.is_some())
    }
}

/// How far the partitions follow the links to the other brokers and the clock
/// guard.
#[derive(Default)]
struct Synced {
    /// The broker session each partition last applied, by peer.
    sessions: BTreeMap<(GroupId, NodeId), LinkSessionId>,
    /// Generation of the links to the other brokers that every partition's
    /// sessions reflect.
    links: Option<u64>,
    /// Partitions not yet compared with `links`.
    unsynced: usize,
    /// Clock guard generation every partition's timers reflect.
    clock: Option<u64>,
}

struct State {
    actors: PartitionActors,
    partitions: Partitions,
    lanes: Lanes,
    memory: ShardMemory,
    synced: Synced,
    routes: frontend::RoutingTable,
    /// Installed with the services, once the frontend binding exists.
    leads: Option<Leads>,
    outbound: Outbounds,
    config: Arc<Config>,
    /// Partition status queries from the admin owner, when one runs.
    admin: Option<crate::admin::ShardLane>,
    /// This shard's reader grants, which the reader PUB admits by.
    grants: Option<ozzy_runtime::frontend::ShardGrants>,
    /// This shard's ID.
    shard: u32,
    /// Runtime logs, when the deployment has a log class.
    runtime: Option<logs::RuntimeLogs>,
    upkeep: upkeep::Upkeep,
}

pub(super) async fn run(
    mut shard: ShardContext,
    journals: Arc<JournalPlan>,
    config: Arc<Config>,
    registrations: mpsc::Sender<Registration>,
    preflight: Arc<tokio::sync::Barrier>,
) -> Result<(), StartupError> {
    journals
        .inspect_recovery_intents(shard.plan.id, shard.io.clone())
        .await?;
    tokio::select! {
        () = shard.shutdown.closed() => return Ok(()),
        _ = preflight.wait() => {},
    }
    let (clients, attached) = attach(shard.plan.id, &config, Kind::Client)?;
    let others = (config.replicated()).then(|| attach(shard.plan.id, &config, Kind::Broker));
    let (brokers, others) = others.transpose()?.unzip();
    let (others, to_others) = others.map(|side| (side.lanes, side.binding)).unzip();
    let lanes = Lanes::new(attached.lanes, others);
    let (mut state, logs) = Box::pin(build(&shard, &journals, config, lanes)).await?;
    let routes = state.route_states()?;
    let (standing, observed) = tokio::sync::watch::channel(Standing::Starting);
    let result = async {
        let registration = Registration {
            id: shard.plan.id,
            standing: observed,
            routes,
            logs,
            clients,
            brokers,
        };
        tokio::select! {
            () = shard.shutdown.closed() => return Ok(()),
            result = registrations.send(registration) => result.map_err(failure)?,
        }
        let bindings = async {
            let clients = attached.binding.await?;
            let brokers = OptionFuture::from(to_others).await.transpose()?;
            Ok::<_, oneshot::error::RecvError>(Bindings { clients, brokers })
        };
        let mut bindings = tokio::select! {
            () = shard.shutdown.closed() => return Ok(()),
            result = bindings => result.map_err(failure)?,
        };
        state.install_services(&bindings.clients)?;
        shard.ready()?;
        serve(&shard, &mut state, &mut bindings, &standing).await
    }
    .await;
    let result = shard.stopping(result);
    // Services and bootstraps go before their actors.
    drop(state.partitions);
    drop(state.outbound);
    // Nobody polls their storage jobs any more. One that waits for the device
    // or keeps a result would hold up the actors, which still need it.
    drop(state.upkeep);
    let runtime = state.runtime.take().map(logs::RuntimeLogs::without_jobs);
    let drained = match (state.actors.stop().await, runtime) {
        // A primary that stopped with everything durable resumes its view
        // at the next start.
        (Ok(stops), Some(runtime)) => runtime.keep_stops(shard.plan.id, stops).await,
        (Ok(_), None) => Ok(()),
        (Err(error), _) => Err(failure(error)),
    };
    result.and(drained)
}

/// Open the control and the data lane for what the dispatcher that serves
/// `kind` receives for shard `id`. It gets the attachment.
fn attach(id: u32, config: &Config, kind: Kind) -> Result<(Attachment, Attached), StartupError> {
    let budgets = config.budget(id)?;
    let maximum = config.buffers.retained_bytes_for_payload(0);
    let control = DataLaneLimits {
        slots: budgets.control.queue_slots,
        maximum_retained_bytes: maximum,
        retained_budget_bytes: budgets.control.bytes.max(maximum * 4) / 2,
    };
    let open = |class, limits| {
        frontend::data_channel(&config.omq, id, kind, class, limits).map_err(failure)
    };
    let (control, controls) = open(Class::Control, control)?;
    let (data, bulk) = open(Class::Data, config.data_lane(id, kind)?)?;
    let (handoff, binding) = oneshot::channel();
    let attachment = Attachment {
        shard: id,
        control,
        data,
        handoff,
    };
    let attached = Attached {
        lanes: [controls, bulk],
        binding,
    };
    Ok((attachment, attached))
}

/// The shard's side of an [`Attachment`].
struct Attached {
    /// Control and data.
    lanes: [DataReceiver; 2],
    binding: oneshot::Receiver<Binding>,
}

impl State {
    /// The route state of each partition clients reach, in shard order, for
    /// the frontend.
    fn route_states(&self) -> Result<Vec<ozzy_proto::directory::RouteState>, StartupError> {
        self.partitions
            .reached_by_clients()
            .map(|(group, partition)| {
                self.actors
                    .route_state(group, partition)
                    .ok_or_else(|| failure("partition without route state"))
            })
            .collect()
    }

    /// Install the services that waited for the links to `clients`, then the
    /// route publisher.
    fn install_services(&mut self, clients: &Binding) -> Result<(), StartupError> {
        for waiting in self.partitions.take_waiting() {
            if let Some(services) = waiting.clients {
                services.install(
                    &mut self.actors,
                    &self.config,
                    &clients.links,
                    self.grants.clone(),
                )?;
            }
            self.actors
                .install_log(waiting.group, waiting.port, waiting.lane)
                .map_err(failure)?;
        }
        let published: Vec<_> = self.partitions.reached_by_clients().collect();
        self.leads = Some(Leads::new(&self.actors, &published, self.config.local)?);
        Ok(())
    }

    /// Answer an admin query, if one came. A stopped admin owner stops the
    /// listening.
    fn poll_admin(&mut self, cx: &Context<'_>) -> Poll<()> {
        let query = match &mut self.admin {
            Some(admin) => ready!(admin.poll_query(cx)),
            None => return Poll::Pending,
        };
        match query {
            Ok(Some((id, request))) => self.answer_admin(id, &request),
            Ok(None) => {}
            Err(_) => self.admin = None,
        }
        Poll::Ready(())
    }

    fn answer_admin(&mut self, id: u64, request: &Request) {
        let reply = match request {
            &Request::MoveLeader { group, to } => match self.actors.hand_over(group, to) {
                Ok(()) => Reply::LeaderMoving,
                Err(error @ HandoverError::Target) => Reply::refused(RefusalKind::Invalid, error),
                Err(error) => Reply::refused(RefusalKind::Busy, error),
            },
            _ => Reply::Partitions(self.partition_statuses()),
        };
        if let Some(admin) = &self.admin {
            admin.answer(id, &reply);
        }
    }

    /// Where the log of `group` ends, once this broker's copy votes and has
    /// applied all it holds. A copy that recovered then holds everything the
    /// other two had confirmed when it did.
    fn voted_end(&self, group: GroupId) -> Option<u64> {
        let mut reached = self.partitions.reached_by_clients();
        let (_, partition) = reached.find(|(id, _)| *id == group)?;
        if let PartitionStatus::Replicated(status) = self.actors.status(group)? {
            let normal = status.normal?;
            if normal.applied.op != normal.accepted.op {
                return None;
            }
        }
        let facts = self.actors.facts(group, partition)?;
        Some(facts.next_offset.get())
    }

    /// The status of every partition clients reach.
    fn partition_statuses(&self) -> admin::Partitions {
        let rows = self.partitions.reached_by_clients();
        let rows = rows.filter_map(|(group, partition)| {
            let status = self.actors.status(group)?;
            let route = self.actors.route_state(group, partition)?;
            let facts = self.actors.facts(group, partition);
            Some(crate::admin::status::partition_status(
                group,
                &status,
                &route,
                facts.as_ref(),
                self.actors.reclaimed_bytes(group),
            ))
        });
        admin::Partitions {
            uptime_ms: 0,
            missing_shards: 0,
            topics: 0,
            replacing: false,
            rows: rows.collect(),
        }
    }
}

/// Ready once a broker peer fell silent or changed what its beats say after
/// this call, which comes before the turn that looks at them. Without
/// beats, never.
fn beats_changed_after(beats: Option<&frontend::Beats>) -> impl Future<Output = ()> {
    let seen = beats.map(|beats| (beats, beats.generation()));
    async move {
        match seen {
            Some((beats, generation)) => beats.changed_after(generation).await,
            None => std::future::pending().await,
        }
    }
}

/// Ready once a link to another broker changed after this call. Without other
/// brokers, never.
fn links_changed_after(links: Option<&frontend::Links>) -> impl Future<Output = ()> {
    let seen = links.map(|links| (links, links.generation()));
    async move {
        match seen {
            Some((links, generation)) => links.changed_after(generation).await,
            None => std::future::pending().await,
        }
    }
}

async fn serve(
    shard: &ShardContext,
    state: &mut State,
    bindings: &mut Bindings,
    standing: &tokio::sync::watch::Sender<Standing>,
) -> Result<(), StartupError> {
    let start = state.config.clocks.time.start();
    let mut alarm = start.alarm();
    // Kept until they complete, so a turn re-registers no idle waker.
    let shutdown = shard.shutdown.closed();
    tokio::pin!(shutdown);
    let links = bindings.brokers.as_ref();
    let links = links.map(|brokers| brokers.links.clone());
    let mut links_changed = Box::pin(links_changed_after(links.as_ref()));
    let clock = state.config.clocks.trust.clone();
    let mut clock_changed = Box::pin(clock.changed_after(clock.generation()));
    let beats = state.config.beats.clone();
    let mut beats_changed = Box::pin(beats_changed_after(beats.as_ref()));
    let (mut leave, mut give_back) = (Leave::new(state), GiveBack::default());
    loop {
        let (clients, brokers) = bindings.room();
        tokio::pin!(clients, brokers);
        let before = *standing.borrow();
        let now = state.standing(before);
        if now != before {
            standing.send_replace(now);
        }
        tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            result = poll_fn(|cx| {
                let now = start.elapsed();
                leave.poll(cx, now, state);
                give_back.poll(now, links.as_ref(), state);
                if let Poll::Ready(result) = state.poll(cx, bindings, now) {
                    return Poll::Ready(result);
                }
                // Wake for the next timer, and for port capacity after a refusal.
                let due = state.next_deadline(now).into_iter();
                let due = due.chain(leave.next_deadline());
                let due = due.chain(give_back.next_deadline()).min();
                let room = (clients.as_mut(), brokers.as_mut());
                if alarm.poll_at(cx, due).is_ready()
                    || state.outbound.poll_room(cx, room).is_ready()
                    || state.poll_admin(cx).is_ready()
                {
                    return Poll::Ready(Ok(()));
                }
                state.lanes.poll_ready(cx)
            }) => {
                if !shard.shutdown.is_closed() {
                    result?;
                }
            },
            () = &mut links_changed => {
                links_changed = Box::pin(links_changed_after(links.as_ref()));
            },
            () = &mut clock_changed => {
                clock_changed = Box::pin(clock.changed_after(clock.generation()));
            },
            () = &mut beats_changed => {
                beats_changed = Box::pin(beats_changed_after(beats.as_ref()));
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The serve loop takes a turn between creating this wait and polling
    /// it.
    #[test]
    fn a_beat_that_changes_before_the_first_poll_ends_the_wait() {
        let timing = frontend::BeatTiming {
            interval: Duration::from_millis(100),
            timeout: Duration::from_secs(1),
        };
        let peer = NodeId::from_bytes([2; 16]);
        let session = LinkSessionId::from_bytes([1; 16]);
        let beats = frontend::Beats::new([0], [peer], timing, 0, || Duration::ZERO);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut changed = std::pin::pin!(beats_changed_after(Some(&beats)));
        beats.observe(peer, session, []);
        assert!(changed.as_mut().poll(&mut cx).is_ready());
        let mut changed = std::pin::pin!(beats_changed_after(Some(&beats)));
        beats.observe(peer, session, []);
        assert!(changed.as_mut().poll(&mut cx).is_pending(), "the same beat");
    }
}
