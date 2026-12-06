use super::{
    Binding, Context, DataInput, Duration, Future, GroupId, Kind, LinkSessionId, NativeReceive,
    PartitionStatus, Poll, ProposalOutcome, StartupError, State, failure,
};
use ozzy_proto::PartitionIncarnation;

impl State {
    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        binding: &mut Binding,
        now: Duration,
    ) -> Poll<Result<(), StartupError>> {
        ozzy_runtime::profiling::event(ozzy_runtime::profiling::Event::ShardTurn);
        let result = self.turn(cx, binding, now);
        match result {
            Ok(()) => Poll::Pending,
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    fn turn(
        &mut self,
        cx: &mut Context<'_>,
        binding: &mut Binding,
        now: Duration,
    ) -> Result<(), StartupError> {
        let _turn = ozzy_runtime::replica_journal::ShardTurn::start();
        // Deliver input before the visits, so a partition handles it in
        // this turn. Input then marks its partition without a wakeup.
        let _deferred = self.actors.defer_wakes();
        self.sync_clock();
        self.sync_sessions(cx, binding, now)?;
        self.receive_inputs(cx, binding, now)?;
        self.outbound.poll(cx, &mut binding.port, now)?;
        let _ = self
            .actors
            .poll_progress(cx, now, |_, message| self.outbound.send(message))
            .map_err(failure)?;
        // Send what the visits queued in this turn, not at the next wakeup.
        self.outbound.poll(cx, &mut binding.port, now)?;
        self.install_recovered(binding)?;
        self.poll_logs(cx, binding, now)?;
        self.poll_bootstrap(cx)?;
        // Installed once the frontend binding exists; startup turns have none.
        if let Some(publisher) = &mut self.publisher {
            let _ = publisher
                .poll_progress(cx, &self.actors, &mut binding.port)
                .map_err(failure)?;
        }
        self.group_cursor = (self.group_cursor + 16) % self.identities.len().max(1);
        Ok(())
    }

    /// Visit every partition after the clock guard resumed or the clock
    /// stepped forward, so each re-arms its release, age retention, and idle
    /// expiry timers by the clock as it is now.
    fn sync_clock(&mut self) {
        let clock = self.config.clock.generation();
        if self.synced.clock.replace(clock) != Some(clock) {
            self.actors.wake_all();
        }
    }

    /// Compare every partition's broker sessions with the frontend after a
    /// link changed or a partition finished recovery, sixteen per turn.
    fn sync_sessions(
        &mut self,
        cx: &mut Context<'_>,
        binding: &Binding,
        now: Duration,
    ) -> Result<(), StartupError> {
        let links = binding.links.generation();
        if self.synced.links != Some(links) {
            self.synced.links = Some(links);
            self.synced.unsynced = self.identities.len();
        }
        for _ in 0..self.synced.unsynced.min(16) {
            self.synced.unsynced -= 1;
            if let Some(&(group, _)) = self.identities.get(self.synced.unsynced) {
                self.sync_group(group, binding, now)?;
            }
        }
        if self.synced.unsynced != 0 {
            cx.waker().wake_by_ref();
        }
        Ok(())
    }

    fn group_indices(&self) -> impl Iterator<Item = usize> + use<> {
        let count = self.identities.len();
        let first = self.group_cursor;
        (0..count.min(16)).map(move |offset| (first + offset) % count)
    }

    pub(super) fn sync_group(
        &mut self,
        group: GroupId,
        binding: &Binding,
        now: Duration,
    ) -> Result<(), StartupError> {
        if !matches!(
            self.actors.status(group),
            Some(PartitionStatus::Replicated(_))
        ) {
            return Ok(());
        }
        for &peer in self.config.remote.control.keys() {
            let key = (group, peer);
            let old = self.synced.sessions.get(&key).copied();
            let new = binding.links.get(peer).map(|link| link.binding.session);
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

    fn poll_bootstrap(&mut self, cx: &mut Context<'_>) -> Result<(), StartupError> {
        for index in self.group_indices() {
            let Some(bootstrap) = &mut self.bootstrap[index] else {
                continue;
            };
            if bootstrap.done {
                continue;
            }
            if let Some(pending) = &mut bootstrap.pending {
                let Poll::Ready(result) = pending.as_mut().poll(cx) else {
                    continue;
                };
                let reply = result.map_err(failure)?;
                bootstrap.pending = None;
                match reply.outcome {
                    ProposalOutcome::Committed { .. } => bootstrap.done = true,
                    ProposalOutcome::Invalid(error) => return Err(failure(error)),
                    ProposalOutcome::NotAdmitted | ProposalOutcome::Unknown => {
                        bootstrap.buffer = Some(reply.buffer);
                    }
                }
                cx.waker().wake_by_ref();
            }
            let ready = match self.actors.status(bootstrap.group) {
                Some(PartitionStatus::Local(_)) => true,
                Some(PartitionStatus::Replicated(status)) => {
                    status.application_ready
                        && self
                            .actors
                            .route_state(bootstrap.group, self.identities[index].1)
                            .is_some_and(|route| route.leader == Some(self.config.local))
                }
                None => false,
            };
            if !bootstrap.done
                && ready
                && let Some(buffer) = bootstrap.buffer.take()
            {
                match bootstrap.submitter.try_submit(buffer) {
                    Ok(pending) => {
                        bootstrap.pending = Some(Box::pin(pending));
                        cx.waker().wake_by_ref();
                    }
                    Err(unsubmitted) => bootstrap.buffer = Some(unsubmitted.buffer),
                }
            }
        }
        Ok(())
    }

    fn install_recovered(&mut self, binding: &Binding) -> Result<(), StartupError> {
        while let Some(group) = self.actors.take_recovered() {
            // Its broker sessions were not applied while it recovered.
            self.synced.links = None;
            let index = *self
                .indices
                .get(&group)
                .ok_or_else(|| failure("unknown recovered group"))?;
            let plan = self
                .recoveries
                .get(&group)
                .ok_or_else(|| failure("unexpected recovery handoff"))?;
            let actor = self
                .actors
                .startup_actor(group)
                .map_err(failure)?
                .ok_or_else(|| failure("unpublished recovery handoff"))?;
            actor
                .bind_receive_owner(&self.memory.replica)
                .map_err(failure)?;
            actor.enable_publication();
            if index >= self.fixed {
                // A runtime log has a log service only.
                let (bootstrap, lane) = super::build::recovered_log(actor, plan)?;
                self.actors.attach_log_lane(group, lane).map_err(failure)?;
                self.bootstrap[index] = Some(bootstrap);
                continue;
            }
            let super::build::RecoveredServices {
                bootstrap,
                native,
                coordinator,
                lane,
            } = super::build::recovered_services(actor, plan, &self.config, &self.memory)?;
            self.actors
                .install_native(native, binding.links.clone())
                .map_err(failure)?;
            self.actors
                .install_coordinator(coordinator, binding.links.clone())
                .map_err(failure)?;
            self.actors.attach_log_lane(group, lane).map_err(failure)?;
            self.actors
                .install_readers(
                    group,
                    ozzy_runtime::replica_actor::SharedReaderConfig {
                        partition: plan.incarnation,
                        limits: self.config.limits,
                        subscriptions: self.config.clients,
                    },
                    binding.links.clone(),
                    self.grants.clone(),
                )
                .map_err(failure)?;
            self.bootstrap[index] = Some(bootstrap);
        }
        Ok(())
    }

    /// When the shard must turn again without a wakeup: a partition timer,
    /// the safety sweep, or a refused reply's retry.
    pub(super) fn next_deadline(&self, now: Duration) -> Option<Duration> {
        self.actors
            .next_deadline()
            .into_iter()
            .chain(self.outbound.next_retry(now))
            .chain(
                self.runtime
                    .as_ref()
                    .and_then(|logs| logs.settling.next_deadline()),
            )
            .min()
    }

    /// Every local partition accepts client work here or knows its remote leader.
    pub(super) fn serving(&self) -> bool {
        self.logs_settled()
            && self
                .identities
                .iter()
                .all(|&(group, partition)| self.client_ready(group, partition))
    }

    /// Whether a runtime log knows its leader. A log that left the shard
    /// waits for none.
    pub(super) fn log_ready(&self, log: GroupId) -> bool {
        self.indices
            .get(&log)
            .is_none_or(|&index| self.client_ready(log, self.identities[index].1))
    }

    /// The partition finished its bootstrap here, or a remote leader serves it.
    fn client_ready(&self, group: GroupId, partition: PartitionIncarnation) -> bool {
        let bootstrapped = self.indices.get(&group).is_some_and(|&index| {
            self.bootstrap[index]
                .as_ref()
                .is_some_and(|bootstrap| bootstrap.done)
        });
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
        binding: &Binding,
        now: Duration,
    ) -> Result<(), StartupError> {
        for lane in [3, 2, 1, 0] {
            self.receive_data(cx, binding, lane, now)?;
        }
        Ok(())
    }

    fn receive_data(
        &mut self,
        cx: &mut Context<'_>,
        binding: &Binding,
        lane: usize,
        now: Duration,
    ) -> Result<(), StartupError> {
        let mut bytes = 0usize;
        for _ in 0..16 {
            if bytes >= 2 * 1024 * 1024 {
                cx.waker().wake_by_ref();
                return Ok(());
            }
            let lanes = &mut self.lanes;
            let (pending, queue) = (&mut lanes.pending[lane], &mut lanes.incoming[lane]);
            let input = if let Some(input) = pending.take() {
                input
            } else if let Some(input) = queue.try_recv().map_err(failure)? {
                input
            } else {
                return Ok(());
            };
            bytes = bytes.saturating_add(input.message.max_message_size_len());
            let current = binding.links.get(input.binding.peer).is_some_and(|link| {
                link.binding == input.binding
                    && self.routes.route(&input.message, input.binding).ok() == Some(input.route)
            });
            if !current {
                continue;
            }
            let result = self.dispatch(&input, binding, now)?;
            if result == NativeReceive::Busy {
                self.lanes.pending[lane] = Some(input);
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
