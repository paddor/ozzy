use super::bootstrap::Bootstrap;
use super::leads::Leads;
use super::partitions::Reach;
use super::{
    Binding, Bindings, Context, DataInput, Duration, GroupId, Kind, Lane, LinkSessionId,
    NativeReceive, PartitionStatus, Poll, Standing, StartupError, State, failure,
};
use ozzy_proto::PartitionIncarnation;

impl State {
    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        bindings: &mut Bindings,
        now: Duration,
    ) -> Poll<Result<(), StartupError>> {
        ozzy_runtime::profiling::event(ozzy_runtime::profiling::Event::ShardTurn);
        let result = self.turn(cx, bindings, now);
        match result {
            Ok(()) => Poll::Pending,
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    fn turn(
        &mut self,
        cx: &mut Context<'_>,
        bindings: &mut Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        let _turn = ozzy_runtime::replica_journal::ShardTurn::start();
        // Deliver input before the visits, so a partition handles it in
        // this turn. Input then marks its partition without a wakeup.
        let _deferred = self.actors.defer_wakes();
        self.sync_clock();
        self.sync_sessions(cx, bindings, now)?;
        self.receive_inputs(cx, bindings, now)?;
        self.outbound.poll(cx, bindings, now)?;
        let _ = self
            .actors
            .poll_progress(cx, now, |cx, message| self.outbound.send(cx, message))
            .map_err(failure)?;
        // The visits may have made room for a refused input. Nothing else has
        // a turn offer it again.
        if self.lanes.refused() && self.actors.visited().progressed {
            cx.waker().wake_by_ref();
        }
        // Send what the visits queued in this turn, not at the next wakeup.
        self.outbound.poll(cx, bindings, now)?;
        self.install_recovered(&bindings.clients)?;
        self.poll_logs(cx, bindings, now)?;
        self.poll_reach(cx, &mut bindings.clients.port)?;
        let settled = self.logs_settled();
        let partitions = (&mut self.actors, &self.partitions);
        self.upkeep.poll(cx, now, partitions, settled);
        self.poll_bootstrap(cx)?;
        if let Some(leads) = &mut self.leads {
            leads.poll(cx, now, &self.actors, &mut bindings.clients.port)?;
        }
        Ok(())
    }

    /// Visit every partition after the clock guard resumed or the clock
    /// stepped forward, so each re-arms its release, age retention, and idle
    /// expiry timers by the clock as it is now.
    fn sync_clock(&mut self) {
        let clock = self.config.clocks.trust.generation();
        if self.synced.clock.replace(clock) != Some(clock) {
            self.actors.wake_all();
        }
    }

    /// Compare every partition's broker sessions with the links after one
    /// changed or a partition finished recovery, sixteen per turn.
    fn sync_sessions(
        &mut self,
        cx: &mut Context<'_>,
        bindings: &Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        let Some(brokers) = &bindings.brokers else {
            return Ok(());
        };
        let links = brokers.links.generation();
        if self.synced.links != Some(links) {
            self.synced.links = Some(links);
            self.synced.unsynced = self.partitions.len();
        }
        for _ in 0..self.synced.unsynced.min(16) {
            self.synced.unsynced -= 1;
            if let Some(partition) = self.partitions.get(self.synced.unsynced) {
                self.sync_group(partition.group, brokers, now)?;
            }
        }
        if self.synced.unsynced != 0 {
            cx.waker().wake_by_ref();
        }
        Ok(())
    }

    /// Give the partition the broker sessions of the current links: replace those
    /// that changed, and end those without a link. Does nothing for a partition
    /// without other copies.
    pub(super) fn sync_group(
        &mut self,
        group: GroupId,
        brokers: &Binding,
        now: Duration,
    ) -> Result<(), StartupError> {
        if !matches!(
            self.actors.status(group),
            Some(PartitionStatus::Replicated(_))
        ) {
            return Ok(());
        }
        for &peer in self.config.remote.peers.keys() {
            let key = (group, peer);
            let old = self.synced.sessions.get(&key).copied();
            let new = brokers.links.get(peer).map(|link| link.binding.session);
            if old == new {
                continue;
            }
            match (old, new) {
                (old, Some(new)) => {
                    let sessions = ozzy_runtime::replica_actor::SessionReplacement {
                        expected: old.unwrap_or(LinkSessionId::from_bytes([0; 16])),
                        replacement: new,
                    };
                    self.actors
                        .replace_session(group, peer, sessions, now)
                        .map_err(failure)?;
                    self.synced.sessions.insert(key, new);
                }
                (Some(old), None) => {
                    self.actors
                        .disconnect_session(group, peer, old, now)
                        .map_err(failure)?;
                    self.synced.sessions.remove(&key);
                }
                (None, None) => {}
            }
        }
        Ok(())
    }

    /// Go on with the proposals that create the visited partitions or give
    /// them another policy. The proposal's answer comes in a visit too.
    fn poll_bootstrap(&mut self, cx: &mut Context<'_>) -> Result<(), StartupError> {
        for &group in &self.actors.visited().groups {
            let Some(partition) = self.partitions.of_mut(group) else {
                continue;
            };
            let incarnation = partition.incarnation;
            let Some(bootstrap) = partition.bootstrap.as_mut().filter(|held| held.wanted()) else {
                continue;
            };
            let leads = match self.actors.status(group) {
                Some(PartitionStatus::Local(_)) => true,
                Some(PartitionStatus::Replicated(status)) => {
                    status.application_ready
                        && self
                            .actors
                            .route_state(group, incarnation)
                            .is_some_and(|route| route.leader == Some(self.config.local))
                }
                None => false,
            };
            if !bootstrap.exists() && self.actors.facts(group, incarnation).is_some() {
                bootstrap.found();
            }
            bootstrap.poll(cx, leads)?;
        }
        Ok(())
    }

    fn install_recovered(&mut self, clients: &Binding) -> Result<(), StartupError> {
        while let Some(group) = self.actors.take_recovered() {
            // Its broker sessions were not applied while it recovered.
            self.synced.links = None;
            let partition = self
                .partitions
                .of_mut(group)
                .ok_or_else(|| failure("unknown recovered group"))?;
            let plan = &partition
                .recovery
                .take()
                .ok_or_else(|| failure("unexpected recovery handoff"))?;
            let actor = self
                .actors
                .startup_actor(group)
                .map_err(failure)?
                .ok_or_else(|| failure("unpublished recovery handoff"))?;
            actor
                .bind_receive_owner(&self.memory.replica)
                .map_err(failure)?;
            let (bootstrap, lane) = match &partition.reach {
                // A runtime log has a log service only.
                Reach::Embedder => super::build::recovered_log(actor, plan)?,
                Reach::Clients(topology) => {
                    let owners = (&*self.config, &self.memory);
                    let super::build::RecoveredServices {
                        bootstrap,
                        clients: services,
                        lane,
                    } = super::build::recovered_services(actor, plan, owners, topology)?;
                    services.install(
                        &mut self.actors,
                        &self.config,
                        &clients.links,
                        self.grants.clone(),
                    )?;
                    (bootstrap, lane)
                }
            };
            partition.bootstrap = Some(bootstrap);
            self.actors.attach_log_lane(group, lane).map_err(failure)?;
        }
        Ok(())
    }

    /// When the shard must turn again without a wakeup: a partition timer,
    /// the safety sweep, or a refused reply's retry.
    pub(super) fn next_deadline(&self, now: Duration) -> Option<Duration> {
        std::iter::once(self.actors.next_deadline())
            .chain(self.outbound.next_retry(now))
            .chain(self.leads.as_ref().and_then(Leads::next_deadline))
            .chain(self.upkeep.next_deadline(self.logs_settled()))
            .chain(
                self.runtime
                    .as_ref()
                    .and_then(|logs| logs.settling.next_deadline()),
            )
            .min()
    }

    /// How far the shard's partitions are, which `before` were as far as it
    /// says. A shard that serves keeps doing so. One whose copies all vote
    /// gets others only while its broker replaces a lost one.
    pub(super) fn standing(&self, before: Standing) -> Standing {
        match before {
            Standing::Starting if !self.serving() => Standing::Starting,
            Standing::Voting if !self.config.logs.replacement.on() => Standing::Voting,
            _ if self.partitions.voting() => Standing::Voting,
            _ => Standing::Serving,
        }
    }

    /// Every local partition accepts client work here or knows its remote leader.
    fn serving(&self) -> bool {
        self.logs_settled()
            && self
                .partitions
                .iter()
                .all(|partition| self.client_ready(partition.group, partition.incarnation))
    }

    /// Whether a runtime log knows its leader. A log that left the shard
    /// waits for none.
    pub(super) fn log_ready(&self, log: GroupId) -> bool {
        self.partitions
            .of(log)
            .is_none_or(|partition| self.client_ready(log, partition.incarnation))
    }

    /// The partition finished its bootstrap here, or a remote leader serves it.
    fn client_ready(&self, group: GroupId, partition: PartitionIncarnation) -> bool {
        let bootstrapped = self
            .partitions
            .of(group)
            .is_some_and(|partition| partition.bootstrap.as_ref().is_some_and(Bootstrap::created));
        if bootstrapped {
            return true;
        }
        // Otherwise another broker must lead the partition and serve its clients.
        self.actors
            .route_state(group, partition)
            .and_then(|route| route.leader)
            .is_some_and(|leader| leader != self.config.local)
    }

    fn receive_inputs(
        &mut self,
        cx: &mut Context<'_>,
        bindings: &Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        for lane in 0..self.lanes.0.len() {
            self.receive_data(cx, bindings, lane, now)?;
        }
        Ok(())
    }

    /// Take in up to one turn of `lane`: sixteen inputs or 2 MiB. An input that
    /// the partition has no room for stays in `pending`, and the later ones of
    /// the lane wait behind it, which keeps their order.
    fn receive_data(
        &mut self,
        cx: &mut Context<'_>,
        bindings: &Bindings,
        lane: usize,
        now: Duration,
    ) -> Result<(), StartupError> {
        let mut bytes = 0usize;
        for _ in 0..16 {
            if bytes >= 2 * 1024 * 1024 {
                cx.waker().wake_by_ref();
                return Ok(());
            }
            let Lane { incoming, pending } = &mut self.lanes.0[lane];
            let input = if let Some(input) = pending.take() {
                input
            } else if let Some(input) = incoming.try_recv().map_err(failure)? {
                input
            } else {
                return Ok(());
            };
            bytes = bytes.saturating_add(input.message.max_message_size_len());
            let binding = match input.binding.kind {
                Kind::Client => Some(&bindings.clients),
                Kind::Broker => bindings.brokers.as_ref(),
            };
            let binding = binding.ok_or_else(|| failure("input of an unknown dispatcher"))?;
            let current = binding.links.get(input.binding.peer).is_some_and(|link| {
                link.binding == input.binding
                    && self.routes.route(&input.message, input.binding).ok() == Some(input.route)
            });
            // Its session ended or its partition left the shard while it was
            // queued.
            if !current {
                continue;
            }
            let result = self.dispatch(&input, binding, now)?;
            if result == NativeReceive::Busy {
                self.lanes.0[lane].pending = Some(input);
                return Ok(());
            }
            if bytes >= 2 * 1024 * 1024 {
                cx.waker().wake_by_ref();
                return Ok(());
            }
            if result == NativeReceive::Ignored {
                ozzy_runtime::profiling::event(ozzy_runtime::profiling::Event::ShardInputDiscarded);
            }
        }
        cx.waker().wake_by_ref();
        Ok(())
    }

    /// Hand one current input to its partition actor. Client work waits in
    /// the actor until the partition serves clients.
    fn dispatch(
        &mut self,
        input: &DataInput,
        binding: &Binding,
        now: Duration,
    ) -> Result<NativeReceive, StartupError> {
        let group = input.route.placement.group;
        if input.binding.kind == Kind::Broker {
            return self.receive_broker(input, binding, now);
        }
        if self.client_ready(group, input.route.placement.partition) {
            self.actors
                .receive_client(group, &input.message, now)
                .map_err(failure)
        } else {
            self.actors
                .defer_client(group, &input.message, now)
                .map_err(failure)
        }
    }

    /// Normal-flow data enters the actor's bounded data intake and may be
    /// refused as busy. Other broker traffic first applies the group's
    /// current sessions.
    fn receive_broker(
        &mut self,
        input: &DataInput,
        binding: &Binding,
        now: Duration,
    ) -> Result<NativeReceive, StartupError> {
        let group = input.route.placement.group;
        // PEER flow PREPAREs and their lossy PUB copies are follower data.
        let data = input.message.part_slice(1).is_some_and(|header| {
            header.get(5).is_some_and(|&opcode| {
                opcode == ozzy_proto::Opcode::PrepareFlow as u8
                    || opcode == ozzy_proto::Opcode::PreparePub as u8
            })
        });
        if !data {
            self.sync_group(group, binding, now)?;
            self.actors
                .receive(group, &input.message, now)
                .map_err(failure)?;
            return Ok(NativeReceive::Accepted);
        }
        let accepted = self
            .actors
            .receive_data(group, &input.message, now)
            .map_err(failure)?;
        Ok(if accepted {
            NativeReceive::Accepted
        } else {
            NativeReceive::Busy
        })
    }
}
