//! One group's states and rebalances, as Kafka's classic coordinator runs
//! them.

use super::member::Member;
use super::roster::Roster;
use super::{Client, Image, Joined, Limits, Synced, member_id};
use crate::api::error;
use crate::membership::{Heartbeat, Join, JoinAnswer, Joined as JoinedMember, Leaving};
use crate::membership::{Sync, SyncAnswer};
use crate::offsets::Commit;
use bytes::Bytes;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

/// Where a group is in its rebalances.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// No members.
    Empty,
    /// Members join again until all have or `deadline` passes.
    Preparing {
        deadline: Instant,
        /// An empty group's wait for more members first.
        initial: Option<Initial>,
    },
    /// The generation is formed; members ask for their assignments.
    Completing,
    /// Members have their assignments.
    Stable,
}

/// An empty group's first rebalance looks at `next` whether members were
/// `added` since the last look. If so, it waits a moment more, but not past
/// `end`, which is its rebalance timeout. If not, it completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Initial {
    next: Instant,
    end: Instant,
    added: bool,
}

/// One group.
#[derive(Debug)]
pub(super) struct Group {
    state: State,
    generation: i32,
    protocol_type: Option<String>,
    protocol: Option<String>,
    pub(super) roster: Roster,
    /// Until when members of the generation may ask for their assignments.
    sync_deadline: Option<Instant>,
    /// The generation whose image is being stored.
    storing: Option<i32>,
    /// Whether an image waits to be taken.
    unstored: bool,
    /// The deadline the coordinator filed for the group.
    pub(super) due: Option<Instant>,
}

impl Group {
    /// An empty group that never had a generation.
    pub(super) fn new() -> Self {
        Self {
            state: State::Empty,
            generation: 0,
            protocol_type: None,
            protocol: None,
            roster: Roster::default(),
            sync_deadline: None,
            storing: None,
            unstored: false,
            due: None,
        }
    }

    /// The group of a stored image: stable with its members, or empty.
    pub(super) fn restore(now: Instant, image: &Image) -> Self {
        let protocol = image.protocol.as_deref();
        let members: Vec<Member> = (image.members.iter())
            .map(|member| Member::restore(now, member, protocol))
            .collect();
        Self {
            state: if members.is_empty() {
                State::Empty
            } else {
                State::Stable
            },
            generation: image.generation,
            protocol_type: image.protocol_type.clone(),
            protocol: image.protocol.clone(),
            roster: Roster::restore(members, image.leader.clone()),
            ..Self::new()
        }
    }

    /// Answer a `JoinGroup`.
    pub(super) fn join(
        &mut self,
        now: Instant,
        limits: &Limits,
        join: &Join<'_>,
        client: Client<'_>,
    ) -> Joined {
        if join.member.is_empty() {
            return self.join_new(now, limits, join, client);
        }
        let roster = &mut self.roster;
        if let Some(index) = roster.pending.iter().position(|(id, _)| id == join.member) {
            roster.pending.remove(index);
            if !roster.fits(self.protocol_type.as_deref(), join, None) {
                return refused(error::INCONSISTENT_GROUP_PROTOCOL, join);
            }
            let member = Member::new(join.member.to_owned(), now, join, client);
            return self.add(now, limits, member, join.protocol_type);
        }
        if roster.fenced(join.instance, join.member) {
            return refused(error::FENCED_INSTANCE_ID, join);
        }
        let Some(index) = roster.index(join.member) else {
            return refused(error::UNKNOWN_MEMBER_ID, join);
        };
        if !roster.fits(self.protocol_type.as_deref(), join, Some(index)) {
            return refused(error::INCONSISTENT_GROUP_PROTOCOL, join);
        }
        self.join_known(now, limits, index, join)
    }

    /// A member the group does not know yet joins.
    fn join_new(
        &mut self,
        now: Instant,
        limits: &Limits,
        join: &Join<'_>,
        client: Client<'_>,
    ) -> Joined {
        let roster = &mut self.roster;
        if !roster.fits(self.protocol_type.as_deref(), join, None) {
            return refused(error::INCONSISTENT_GROUP_PROTOCOL, join);
        }
        if let Some(instance) = join.instance {
            if let Some(index) = roster.by_instance(instance) {
                // A static member back under a new member ID fences the
                // one it replaces.
                roster.remove(index, error::FENCED_INSTANCE_ID);
            } else if roster.full(limits.members) {
                return refused(error::GROUP_MAX_SIZE_REACHED, join);
            }
            let member = Member::new(member_id(instance), now, join, client);
            return self.add(now, limits, member, join.protocol_type);
        }
        if roster.full(limits.members) {
            return refused(error::GROUP_MAX_SIZE_REACHED, join);
        }
        let id = member_id(client.id);
        if client.version >= 4 {
            let session = Duration::from_millis(u64::try_from(join.session_ms).unwrap_or(0));
            roster.pending.push((id.clone(), now + session));
            return Joined::Now(JoinAnswer::error(error::MEMBER_ID_REQUIRED, &id));
        }
        let member = Member::new(id, now, join, client);
        self.add(now, limits, member, join.protocol_type)
    }

    /// A member the group knows joins again.
    fn join_known(
        &mut self,
        now: Instant,
        limits: &Limits,
        index: usize,
        join: &Join<'_>,
    ) -> Joined {
        let same = self.roster.members[index].same_protocols(join);
        let leads = self.roster.leads(join.member);
        match self.state {
            State::Empty => refused(error::UNKNOWN_MEMBER_ID, join),
            // It missed its answer, or rejoins with nothing new: the
            // generation stands. A leader rejoining rebalances.
            State::Completing if same => Joined::Now(self.join_answer(index)),
            State::Stable if same && !leads => Joined::Now(self.join_answer(index)),
            State::Preparing { .. } | State::Completing | State::Stable => {
                let (reply, answer) = oneshot::channel();
                let member = &mut self.roster.members[index];
                member.update(now, join);
                member.hold_join(reply);
                self.rebalance(now, limits);
                Joined::Held(answer)
            }
        }
    }

    /// Add `member`, which joins a group of kind `kind`, and let it wait
    /// for the rebalance it starts.
    fn add(&mut self, now: Instant, limits: &Limits, mut member: Member, kind: &str) -> Joined {
        let (reply, answer) = oneshot::channel();
        member.hold_join(reply);
        let roster = &mut self.roster;
        roster.leader.get_or_insert_with(|| member.id.clone());
        if roster.members.is_empty() {
            self.protocol_type = Some(kind.to_owned());
        }
        roster.members.push(member);
        if let State::Preparing {
            initial: Some(initial),
            ..
        } = &mut self.state
        {
            initial.added = true;
        }
        self.rebalance(now, limits);
        Joined::Held(answer)
    }

    /// Start a rebalance unless one runs, then complete it if it can.
    fn rebalance(&mut self, now: Instant, limits: &Limits) {
        if !matches!(self.state, State::Preparing { .. }) {
            if self.state == State::Completing {
                for member in &mut self.roster.members {
                    if let Some(syncing) = member.syncing.take() {
                        let _ = syncing.send(SyncAnswer::error(error::REBALANCE_IN_PROGRESS));
                        // Answered: its session runs again from here.
                        member.alive(now);
                    }
                }
            }
            let rebalance = self.roster.rebalance_timeout();
            let deadline = now + rebalance;
            let initial = (self.state == State::Empty).then(|| Initial {
                next: now + limits.initial_delay.min(rebalance),
                end: deadline,
                added: false,
            });
            self.state = State::Preparing { deadline, initial };
            self.sync_deadline = None;
        }
        self.try_complete(now, limits);
    }

    /// Complete the rebalance once every member joined again, its deadline
    /// passed, or an empty group's wait ended.
    fn try_complete(&mut self, now: Instant, limits: &Limits) {
        let State::Preparing { deadline, initial } = &mut self.state else {
            return;
        };
        if let Some(initial) = initial {
            if now < initial.next {
                return;
            }
            if initial.added && initial.next < initial.end {
                initial.added = false;
                initial.next = (initial.next + limits.initial_delay).min(initial.end);
                if now < initial.next {
                    return;
                }
            }
        } else if now < *deadline && !self.roster.all_joined() {
            return;
        }
        self.complete(now);
    }

    /// Form the next generation from the members that joined again.
    fn complete(&mut self, now: Instant) {
        self.roster.drop_absent();
        self.generation = self.generation.wrapping_add(1).max(1);
        self.storing = None;
        if self.roster.members.is_empty() {
            self.state = State::Empty;
            self.protocol = None;
            self.roster.leader = None;
            self.unstored = true;
            return;
        }
        self.protocol = self.roster.choose();
        self.state = State::Completing;
        self.sync_deadline = Some(now + self.roster.rebalance_timeout());
        for index in 0..self.roster.members.len() {
            let answer = self.join_answer(index);
            let member = &mut self.roster.members[index];
            member.synced = false;
            member.alive(now);
            if let Some(joining) = member.joining.take() {
                let _ = joining.send(answer);
            }
        }
    }

    /// The `JoinGroup` answer of the member at `index` in the current
    /// generation. The leader learns every member's metadata.
    fn join_answer(&self, index: usize) -> JoinAnswer {
        let member = &self.roster.members[index];
        let protocol = self.protocol.as_deref().unwrap_or_default();
        let members = if self.roster.leads(&member.id) {
            (self.roster.members.iter())
                .map(|other| JoinedMember {
                    member: other.id.clone(),
                    instance: other.instance.clone(),
                    metadata: other.metadata(protocol),
                })
                .collect()
        } else {
            Vec::new()
        };
        JoinAnswer {
            error: error::NONE,
            generation: self.generation,
            protocol_type: self.protocol_type.clone(),
            protocol: self.protocol.clone(),
            leader: self.roster.leader.clone().unwrap_or_default(),
            member: member.id.clone(),
            members,
        }
    }

    /// The member at `index` of the current generation, checked as Kafka
    /// checks a `SyncGroup`, `Heartbeat`, or commit.
    fn check(&self, member: &str, instance: Option<&str>, generation: i32) -> Result<usize, i16> {
        if self.roster.fenced(instance, member) {
            return Err(error::FENCED_INSTANCE_ID);
        }
        let index = self.roster.index(member).ok_or(error::UNKNOWN_MEMBER_ID)?;
        if generation != self.generation {
            return Err(error::ILLEGAL_GENERATION);
        }
        Ok(index)
    }

    /// Answer a `SyncGroup`. The leader's sends every member's assignment;
    /// it is stored before anyone is answered.
    pub(super) fn sync(&mut self, now: Instant, sync: &Sync<'_>) -> Synced {
        let refused = |code| Synced::Now(SyncAnswer::error(code));
        let index = match self.check(sync.member, sync.instance, sync.generation) {
            Ok(index) => index,
            Err(code) => return refused(code),
        };
        let kind = sync
            .protocol_type
            .is_some_and(|kind| self.protocol_type.as_deref() != Some(kind));
        let protocol = sync
            .protocol
            .is_some_and(|name| self.protocol.as_deref() != Some(name));
        if kind || protocol {
            return refused(error::INCONSISTENT_GROUP_PROTOCOL);
        }
        self.roster.members[index].alive(now);
        match self.state {
            State::Empty => refused(error::UNKNOWN_MEMBER_ID),
            State::Preparing { .. } => refused(error::REBALANCE_IN_PROGRESS),
            State::Stable => {
                self.synced(index);
                Synced::Now(self.sync_answer(index))
            }
            State::Completing => {
                let (reply, answer) = oneshot::channel();
                self.roster.members[index].hold_sync(reply);
                if self.roster.leads(sync.member) && self.storing.is_none() {
                    for member in &mut self.roster.members {
                        let given = sync.assignments.iter().find(|(id, _)| *id == member.id);
                        let given = given.map(|(_, assignment)| *assignment);
                        member.assignment = Bytes::copy_from_slice(given.unwrap_or_default());
                    }
                    self.storing = Some(self.generation);
                    self.unstored = true;
                }
                self.synced(index);
                Synced::Held(answer)
            }
        }
    }

    /// The member at `index` asked for its assignment.
    fn synced(&mut self, index: usize) {
        self.roster.members[index].synced = true;
        if self.roster.members.iter().all(|member| member.synced) {
            self.sync_deadline = None;
        }
    }

    fn sync_answer(&self, index: usize) -> SyncAnswer {
        SyncAnswer {
            error: error::NONE,
            protocol_type: self.protocol_type.clone(),
            protocol: self.protocol.clone(),
            assignment: self.roster.members[index].assignment.clone(),
        }
    }

    /// Whether the image of `generation` was stored. Its held `SyncGroup`
    /// requests get their assignments, or on failure an error and a new
    /// rebalance.
    pub(super) fn stored(&mut self, now: Instant, limits: &Limits, generation: i32, stored: bool) {
        if self.storing != Some(generation) {
            return;
        }
        self.storing = None;
        if self.state != State::Completing || generation != self.generation {
            return;
        }
        if !stored {
            for member in &mut self.roster.members {
                member.fail(error::COORDINATOR_NOT_AVAILABLE);
                member.alive(now);
            }
            self.rebalance(now, limits);
            return;
        }
        self.state = State::Stable;
        for index in 0..self.roster.members.len() {
            let answer = self.sync_answer(index);
            let member = &mut self.roster.members[index];
            if let Some(syncing) = member.syncing.take() {
                let _ = syncing.send(answer);
                member.alive(now);
            }
        }
    }

    /// The Kafka code for an `OffsetCommit` by `member`, checked as Kafka's
    /// classic coordinator checks one. Generation -1 commits for an empty
    /// group, as admin tools and consumers without a group do. A valid
    /// commit in a stable group counts as a heartbeat.
    pub(super) fn commit(&mut self, now: Instant, commit: &Commit<'_>) -> i16 {
        let (member, instance, generation) = (commit.member, commit.instance, commit.generation);
        let transaction = commit.transaction.is_some();
        if generation < 0 && self.state == State::Empty {
            return error::NONE;
        }
        if generation < 0 && member.is_empty() && instance.is_none() {
            return if transaction {
                error::NONE
            } else {
                error::UNKNOWN_MEMBER_ID
            };
        }
        let index = match self.check(member, instance, generation) {
            Ok(index) => index,
            Err(code) => return code,
        };
        match self.state {
            State::Completing if !transaction => error::REBALANCE_IN_PROGRESS,
            State::Stable if !transaction => {
                self.roster.members[index].alive(now);
                error::NONE
            }
            _ => error::NONE,
        }
    }

    /// Whether the group has no members, nor members given an ID.
    pub(super) fn is_empty(&self) -> bool {
        self.state == State::Empty && self.roster.pending.is_empty()
    }

    /// The group's state, as Kafka names it.
    pub(super) const fn state_name(&self) -> &'static str {
        match self.state {
            State::Empty => "Empty",
            State::Preparing { .. } => "PreparingRebalance",
            State::Completing => "CompletingRebalance",
            State::Stable => "Stable",
        }
    }

    /// The group's kind, such as `consumer`; empty for none.
    pub(super) fn protocol_type(&self) -> &str {
        self.protocol_type.as_deref().unwrap_or_default()
    }

    /// The group as `DescribeGroups` gives it: members carry their
    /// metadata and assignment only once stable, as in Kafka.
    pub(super) fn describe(&self) -> super::Described {
        let stable = self.state == State::Stable;
        let protocol = self.protocol.as_deref().filter(|_| stable);
        let members = self.roster.members.iter().map(|member| {
            let mut image = member.image(protocol);
            if !stable {
                image.assignment = Bytes::new();
            }
            image
        });
        super::Described {
            state: self.state_name(),
            protocol_type: self.protocol_type().to_owned(),
            protocol: protocol.unwrap_or_default().to_owned(),
            members: members.collect(),
        }
    }

    /// Answer a `Heartbeat` with its Kafka code.
    pub(super) fn heartbeat(&mut self, now: Instant, beat: &Heartbeat<'_>) -> i16 {
        let index = match self.check(beat.member, beat.instance, beat.generation) {
            Ok(index) => index,
            Err(code) => return code,
        };
        self.roster.members[index].alive(now);
        match self.state {
            State::Empty => error::UNKNOWN_MEMBER_ID,
            State::Preparing { .. } => error::REBALANCE_IN_PROGRESS,
            State::Completing | State::Stable => error::NONE,
        }
    }

    /// Remove a member that leaves. Gives its Kafka code.
    pub(super) fn leave(&mut self, now: Instant, limits: &Limits, leaving: &Leaving<'_>) -> i16 {
        let roster = &mut self.roster;
        let index = if leaving.member.is_empty() {
            // A static member removed by its instance ID, as admin tools do.
            leaving
                .instance
                .and_then(|instance| roster.by_instance(instance))
        } else if let Some(index) = roster
            .pending
            .iter()
            .position(|(id, _)| id == leaving.member)
        {
            roster.pending.remove(index);
            self.try_complete(now, limits);
            return error::NONE;
        } else if roster.fenced(leaving.instance, leaving.member) {
            return error::FENCED_INSTANCE_ID;
        } else {
            roster.index(leaving.member)
        };
        let Some(index) = index else {
            return error::UNKNOWN_MEMBER_ID;
        };
        self.remove(now, limits, index);
        error::NONE
    }

    /// Remove the member at `index` and rebalance the rest.
    fn remove(&mut self, now: Instant, limits: &Limits, index: usize) {
        self.roster.remove(index, error::UNKNOWN_MEMBER_ID);
        match self.state {
            State::Empty => {}
            State::Preparing { .. } => self.try_complete(now, limits),
            State::Completing | State::Stable => self.rebalance(now, limits),
        }
    }

    /// Act on what is due at `now`: handed-out IDs and sessions that ran
    /// out, members that never asked for their assignment, and rebalances
    /// whose wait ended.
    pub(super) fn tick(&mut self, now: Instant, limits: &Limits) {
        if self.roster.expire_pending(now) {
            self.try_complete(now, limits);
        }
        if self.sync_deadline.is_some_and(|until| until <= now) {
            self.sync_deadline = None;
            while let Some(index) = self.roster.members.iter().position(|member| !member.synced) {
                self.roster.remove(index, error::REBALANCE_IN_PROGRESS);
            }
            self.rebalance(now, limits);
        }
        while let Some(index) = self.roster.expired(now) {
            self.remove(now, limits, index);
        }
        self.try_complete(now, limits);
    }

    /// When [`Self::tick`] next has work.
    pub(super) fn deadline(&self) -> Option<Instant> {
        let rebalance = match self.state {
            State::Preparing {
                initial: Some(initial),
                ..
            } => Some(initial.next),
            State::Preparing { deadline, .. } => Some(deadline),
            State::Empty | State::Completing | State::Stable => None,
        };
        [rebalance, self.sync_deadline, self.roster.deadline()]
            .into_iter()
            .flatten()
            .min()
    }

    /// The image of the current generation, once per generation formed or
    /// emptied.
    pub(super) fn take_image(&mut self, name: &str) -> Option<Image> {
        if !std::mem::take(&mut self.unstored) {
            return None;
        }
        let protocol = self.protocol.as_deref();
        Some(Image {
            group: name.to_owned(),
            generation: self.generation,
            protocol_type: self.protocol_type.clone(),
            protocol: self.protocol.clone(),
            leader: self.roster.leader.clone(),
            members: (self.roster.members.iter())
                .map(|member| member.image(protocol))
                .collect(),
        })
    }
}

/// A `JoinGroup` answered at once with `code`.
fn refused(code: i16, join: &Join<'_>) -> Joined {
    Joined::Now(JoinAnswer::error(code, join.member))
}
