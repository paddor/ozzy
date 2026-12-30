mod bootstrap;
mod build;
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
use leads::Leads;
use leave::Leave;
use partitions::Partitions;

use super::{
    Binding, Registration, Standing,
    config::{COORDINATOR_PLANS, Config, WRITER_WINDOW, WRITERS},
    failure,
    outbound::Outbound,
};
use crate::{JournalConfig, JournalPlan, ShardContext, ShardMemory, StartupError};
use ozzy_proto::{
    GroupId, LinkSessionId, NodeId,
    admin::{self, RefusalKind, Reply, Request},
    append::Policy,
};
use ozzy_runtime::{
    dispatch::Class,
    frontend::{self, DataInput, DataLaneLimits, DataReceiver, DataSender, Kind},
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

/// The shard's inbound lanes: data, replica, control, replica control.
struct Lanes {
    incoming: [DataReceiver; 4],
    /// One input per lane that its actor could not take yet.
    pending: [Option<DataInput>; 4],
}

impl Lanes {
    /// Whether a turn can take an input. A lane whose last input its actor
    /// could not take yet waits for that one first.
    fn poll_ready(&mut self, cx: &Context<'_>) -> Poll<Result<(), StartupError>> {
        for lane in [3, 2, 1, 0] {
            if self.pending[lane].is_none()
                && let Poll::Ready(ready) = self.incoming[lane].poll_ready(cx)
            {
                return Poll::Ready(ready.map_err(failure));
            }
        }
        Poll::Pending
    }

    /// Whether a partition refused an input that waits here. The later inputs
    /// of its lane wait behind it.
    fn refused(&self) -> bool {
        self.pending.iter().any(Option::is_some)
    }
}

/// How far the partitions follow the frontend's links and the clock guard.
#[derive(Default)]
struct Synced {
    /// The broker session each partition last applied, by peer.
    sessions: BTreeMap<(GroupId, NodeId), LinkSessionId>,
    /// Frontend link generation that every partition's sessions reflect.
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
    outbound: Outbound,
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
    let (senders, incoming) = open_lanes(shard.plan.id, &config)?;
    let (mut state, logs) = Box::pin(build(&shard, &journals, config, incoming)).await?;
    let routes = state.route_states()?;
    let (standing, observed) = tokio::sync::watch::channel(Standing::Starting);
    let result = async {
        let (handoff, binding) = oneshot::channel();
        let registration = Registration {
            id: shard.plan.id,
            standing: observed,
            sender: senders.control,
            broker_control: senders.broker_control,
            data: senders.data,
            replica: senders.replica,
            routes,
            logs,
            handoff,
        };
        tokio::select! {
            () = shard.shutdown.closed() => return Ok(()),
            result = registrations.send(registration) => result.map_err(failure)?,
        }
        let mut binding = tokio::select! {
            () = shard.shutdown.closed() => return Ok(()),
            result = binding => result.map_err(failure)?,
        };
        state.install_services(&binding)?;
        shard.ready()?;
        serve(&shard, &mut state, &mut binding, &standing).await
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

/// Senders of the shard's four inbound lanes, registered with the frontend.
struct LaneSenders {
    data: DataSender,
    replica: DataSender,
    control: DataSender,
    broker_control: DataSender,
}

/// Open the client and broker data and control lanes of shard `id`. The
/// receivers are ordered data, replica, control, replica control.
fn open_lanes(id: u32, config: &Config) -> Result<(LaneSenders, [DataReceiver; 4]), StartupError> {
    let budgets = config.budget(id)?;
    let lane = |kind, class| {
        let limits = match class {
            Class::Data => config.data_lane(id, kind)?,
            Class::Control => {
                let maximum = config.buffers.retained_bytes_for_payload(0);
                DataLaneLimits {
                    slots: budgets.control.queue_slots,
                    maximum_retained_bytes: maximum,
                    retained_budget_bytes: budgets.control.bytes.max(maximum * 4) / 2,
                }
            }
        };
        frontend::data_channel(&config.omq, id, kind, class, limits).map_err(failure)
    };
    let (data, data_receiver) = lane(Kind::Client, Class::Data)?;
    let (replica, replica_receiver) = lane(Kind::Broker, Class::Data)?;
    let (control, control_receiver) = lane(Kind::Client, Class::Control)?;
    let (broker_control, replica_control) = lane(Kind::Broker, Class::Control)?;
    Ok((
        LaneSenders {
            data,
            replica,
            control,
            broker_control,
        },
        [
            data_receiver,
            replica_receiver,
            control_receiver,
            replica_control,
        ],
    ))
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

    /// Install the services that waited for the frontend binding on its
    /// links, then the route publisher.
    fn install_services(&mut self, binding: &Binding) -> Result<(), StartupError> {
        for waiting in self.partitions.take_waiting() {
            if let Some(clients) = waiting.clients {
                clients.install(
                    &mut self.actors,
                    &self.config,
                    &binding.links,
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

async fn serve(
    shard: &ShardContext,
    state: &mut State,
    binding: &mut Binding,
    standing: &tokio::sync::watch::Sender<Standing>,
) -> Result<(), StartupError> {
    let start = state.config.clocks.time.start();
    let mut alarm = start.alarm();
    // Kept until they complete, so a turn re-registers no idle waker.
    let shutdown = shard.shutdown.closed();
    tokio::pin!(shutdown);
    let links = binding.links.clone();
    let mut links_changed = Box::pin(links.changed_after(links.generation()));
    let clock = state.config.clocks.trust.clone();
    let mut clock_changed = Box::pin(clock.changed_after(clock.generation()));
    let beats = state.config.beats.clone();
    let mut beats_changed = Box::pin(beats_changed_after(beats.as_ref()));
    let mut leave = Leave::new(state);
    loop {
        let port_generation = binding.port.generation();
        let port = binding.port.changed_after(port_generation);
        tokio::pin!(port);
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
                if let Poll::Ready(result) = state.poll(cx, binding, now) {
                    return Poll::Ready(result);
                }
                // Wake for the next timer, and for port capacity after a refusal.
                let due = state.next_deadline(now).into_iter();
                let due = due.chain(leave.next_deadline()).min();
                if alarm.poll_at(cx, due).is_ready()
                    || state.outbound.port_refused() && port.as_mut().poll(cx).is_ready()
                {
                    return Poll::Ready(Ok(()));
                }
                if state.poll_admin(cx).is_ready() {
                    return Poll::Ready(Ok(()));
                }
                state.lanes.poll_ready(cx)
            }) => {
                if !shard.shutdown.is_closed() {
                    result?;
                }
            },
            () = &mut links_changed => {
                links_changed = Box::pin(links.changed_after(links.generation()));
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
