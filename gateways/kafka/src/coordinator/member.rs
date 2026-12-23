//! One member of a group, and the requests it holds.

use super::{Client, ImageMember};
use crate::api::error;
use crate::membership::{Join, JoinAnswer, SyncAnswer};
use bytes::Bytes;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

/// One member of a group.
#[derive(Debug)]
pub(super) struct Member {
    pub(super) id: String,
    pub(super) instance: Option<String>,
    client: String,
    host: String,
    session: Duration,
    pub(super) rebalance: Duration,
    /// The protocols it speaks, by preference, with its metadata for each.
    protocols: Vec<(String, Bytes)>,
    /// The partitions the leader gave it in the current generation.
    pub(super) assignment: Bytes,
    /// Its `JoinGroup` that waits for the rebalance to complete.
    pub(super) joining: Option<oneshot::Sender<JoinAnswer>>,
    /// Its `SyncGroup` that waits for the assignment to be stored.
    pub(super) syncing: Option<oneshot::Sender<SyncAnswer>>,
    /// Whether it asked for its assignment in the current generation.
    pub(super) synced: bool,
    /// When it leaves the group unless it is heard from.
    pub(super) expires: Instant,
}

impl Member {
    /// A member that joins with `join`.
    pub(super) fn new(id: String, now: Instant, join: &Join<'_>, client: Client<'_>) -> Self {
        let mut member = Self {
            id,
            instance: join.instance.map(str::to_owned),
            client: client.id.to_owned(),
            host: client.host.to_owned(),
            session: Duration::ZERO,
            rebalance: Duration::ZERO,
            protocols: Vec::new(),
            assignment: Bytes::new(),
            joining: None,
            syncing: None,
            synced: false,
            expires: now,
        };
        member.update(now, join);
        member
    }

    /// A member of a stored generation, alive for a full session from
    /// `now`.
    pub(super) fn restore(now: Instant, stored: &ImageMember, protocol: Option<&str>) -> Self {
        Self {
            id: stored.member.clone(),
            instance: stored.instance.clone(),
            client: stored.client.clone(),
            host: stored.host.clone(),
            session: stored.session,
            rebalance: stored.rebalance,
            protocols: protocol
                .map(|name| (name.to_owned(), stored.subscription.clone()))
                .into_iter()
                .collect(),
            assignment: stored.assignment.clone(),
            joining: None,
            syncing: None,
            synced: true,
            expires: now + stored.session,
        }
    }

    /// Take the timeouts and protocols of `join`.
    pub(super) fn update(&mut self, now: Instant, join: &Join<'_>) {
        self.session = Duration::from_millis(u64::try_from(join.session_ms).unwrap_or(0));
        // Without a rebalance timeout the session timeout serves.
        self.rebalance = match u64::try_from(join.rebalance_ms) {
            Ok(rebalance) if rebalance > 0 => Duration::from_millis(rebalance),
            _ => self.session,
        };
        self.protocols = (join.protocols.iter())
            .map(|(name, metadata)| ((*name).to_owned(), Bytes::copy_from_slice(metadata)))
            .collect();
        self.alive(now);
    }

    /// The member was heard from: its session starts again.
    pub(super) fn alive(&mut self, now: Instant) {
        self.expires = now + self.session;
    }

    /// Whether it speaks protocol `name`.
    pub(super) fn speaks(&self, name: &str) -> bool {
        self.protocols.iter().any(|(spoken, _)| spoken == name)
    }

    /// Whether `join` names the protocols and metadata it has.
    pub(super) fn same_protocols(&self, join: &Join<'_>) -> bool {
        self.protocols.len() == join.protocols.len()
            && (self.protocols.iter().zip(&join.protocols))
                .all(|((name, metadata), (asked, sent))| name == asked && metadata == sent)
    }

    /// Its protocols by preference.
    pub(super) fn protocols(&self) -> impl Iterator<Item = &str> {
        self.protocols.iter().map(|(name, _)| name.as_str())
    }

    /// Its metadata for protocol `name`.
    pub(super) fn metadata(&self, name: &str) -> Bytes {
        let found = self.protocols.iter().find(|(spoken, _)| spoken == name);
        found
            .map(|(_, metadata)| metadata.clone())
            .unwrap_or_default()
    }

    /// Whether it holds a request whose answer is still waited for.
    /// Otherwise only its session keeps it.
    pub(super) fn waits(&self) -> bool {
        self.joining.as_ref().is_some_and(|join| !join.is_closed())
            || self.syncing.as_ref().is_some_and(|sync| !sync.is_closed())
    }

    /// Bytes its metadata and its assignment take.
    pub(super) fn bytes(&self) -> usize {
        let metadata = self.protocols.iter().map(|(_, metadata)| metadata.len());
        metadata.sum::<usize>() + self.assignment.len()
    }

    /// Hold `reply` as its `JoinGroup` answer. A join it held before is
    /// told to join again.
    pub(super) fn hold_join(&mut self, reply: oneshot::Sender<JoinAnswer>) {
        if let Some(before) = self.joining.replace(reply) {
            let _ = before.send(JoinAnswer::error(error::REBALANCE_IN_PROGRESS, &self.id));
        }
    }

    /// Hold `reply` as its `SyncGroup` answer, the same way.
    pub(super) fn hold_sync(&mut self, reply: oneshot::Sender<SyncAnswer>) {
        if let Some(before) = self.syncing.replace(reply) {
            let _ = before.send(SyncAnswer::error(error::REBALANCE_IN_PROGRESS));
        }
    }

    /// Answer whatever it holds with `code`.
    pub(super) fn fail(&mut self, code: i16) {
        if let Some(joining) = self.joining.take() {
            let _ = joining.send(JoinAnswer::error(code, &self.id));
        }
        if let Some(syncing) = self.syncing.take() {
            let _ = syncing.send(SyncAnswer::error(code));
        }
    }

    /// The member as a stored generation keeps it.
    pub(super) fn image(&self, protocol: Option<&str>) -> ImageMember {
        ImageMember {
            member: self.id.clone(),
            instance: self.instance.clone(),
            client: self.client.clone(),
            host: self.host.clone(),
            session: self.session,
            rebalance: self.rebalance,
            subscription: protocol.map(|name| self.metadata(name)).unwrap_or_default(),
            assignment: self.assignment.clone(),
        }
    }
}
