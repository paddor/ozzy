//! Who is in a group: its members in join order, its leader, and the
//! member IDs handed out to members that did not join with them yet.

use super::member::Member;
use crate::membership::Join;
use std::time::Duration;
use tokio::time::Instant;

/// The members of one group.
#[derive(Debug, Default)]
pub(super) struct Roster {
    /// In join order.
    pub(super) members: Vec<Member>,
    pub(super) leader: Option<String>,
    /// Member IDs handed out, each until its session would end.
    pub(super) pending: Vec<(String, Instant)>,
}

impl Roster {
    /// The members of a stored generation.
    pub(super) const fn restore(members: Vec<Member>, leader: Option<String>) -> Self {
        Self {
            members,
            leader,
            pending: Vec::new(),
        }
    }

    pub(super) fn index(&self, member: &str) -> Option<usize> {
        self.members.iter().position(|kept| kept.id == member)
    }

    /// The member with instance ID `instance`.
    pub(super) fn by_instance(&self, instance: &str) -> Option<usize> {
        (self.members.iter()).position(|kept| kept.instance.as_deref() == Some(instance))
    }

    /// Whether `instance` belongs to a member other than `member`.
    pub(super) fn fenced(&self, instance: Option<&str>, member: &str) -> bool {
        instance
            .and_then(|instance| self.by_instance(instance))
            .is_some_and(|index| self.members[index].id != member)
    }

    /// Whether the group has room for one more member.
    pub(super) fn full(&self, most: usize) -> bool {
        self.members.len() + self.pending.len() >= most
    }

    /// Whether a member with `join`'s protocols fits a group of kind
    /// `kind`, besides the member at `except`.
    pub(super) fn fits(&self, kind: Option<&str>, join: &Join<'_>, except: Option<usize>) -> bool {
        if join.protocol_type.is_empty() || join.protocols.is_empty() {
            return false;
        }
        let others: Vec<&Member> = (self.members.iter().enumerate())
            .filter(|(index, _)| Some(*index) != except)
            .map(|(_, member)| member)
            .collect();
        others.is_empty()
            || kind == Some(join.protocol_type)
                && (join.protocols.iter())
                    .any(|(name, _)| others.iter().all(|member| member.speaks(name)))
    }

    /// Whether every member joined again and no handed-out ID is pending.
    pub(super) fn all_joined(&self) -> bool {
        self.pending.is_empty() && self.members.iter().all(|member| member.joining.is_some())
    }

    /// The longest rebalance timeout of the members.
    pub(super) fn rebalance_timeout(&self) -> Duration {
        let longest = self.members.iter().map(|member| member.rebalance).max();
        longest.unwrap_or_default()
    }

    /// Remove the member at `index`, answering what it holds with `code`.
    pub(super) fn remove(&mut self, index: usize, code: i16) -> Member {
        let mut gone = self.members.remove(index);
        gone.fail(code);
        self.lead_after(&gone.id);
        gone
    }

    /// Drop the dynamic members that did not join again. Static members
    /// keep their place until their session ends.
    pub(super) fn drop_absent(&mut self) {
        self.members
            .retain(|member| member.joining.is_some() || member.instance.is_some());
        if let Some(leader) = self.leader.clone() {
            self.lead_after(&leader);
        }
        self.pending.clear();
    }

    /// A new leader if the leader is gone: the first member that joined
    /// again, else the first member.
    fn lead_after(&mut self, gone: &str) {
        if self.leader.as_deref() == Some(gone) && self.index(gone).is_none() {
            let first = self.members.iter().find(|member| member.joining.is_some());
            self.leader = first
                .or(self.members.first())
                .map(|member| member.id.clone());
        }
    }

    /// The protocol every member speaks that most members prefer. A tie
    /// goes to the first member's preference.
    pub(super) fn choose(&self) -> Option<String> {
        let first = self.members.first()?;
        let shared: Vec<&str> = (first.protocols())
            .filter(|name| self.members.iter().all(|member| member.speaks(name)))
            .collect();
        let mut best: Option<(&str, usize)> = None;
        for name in &shared {
            let votes = (self.members.iter())
                .filter(|member| vote(member, &shared) == Some(name))
                .count();
            if best.is_none_or(|(_, most)| votes > most) {
                best = Some((name, votes));
            }
        }
        best.map(|(name, _)| name.to_owned())
    }

    /// Whether `member` leads.
    pub(super) fn leads(&self, member: &str) -> bool {
        self.leader.as_deref() == Some(member)
    }

    /// Drop the handed-out IDs whose time ran out. Gives whether any was.
    pub(super) fn expire_pending(&mut self, now: Instant) -> bool {
        let before = self.pending.len();
        self.pending.retain(|(_, until)| *until > now);
        self.pending.len() != before
    }

    /// The first member whose session ended. The session of a member that
    /// waits for an answer starts again instead.
    pub(super) fn expired(&mut self, now: Instant) -> Option<usize> {
        (self.members.iter_mut()).position(|member| {
            let ended = member.expires <= now;
            if ended && member.waits() {
                member.alive(now);
            }
            member.expires <= now
        })
    }

    /// Bytes its members' metadata and assignments take.
    pub(super) fn bytes(&self) -> usize {
        self.members.iter().map(Member::bytes).sum()
    }

    /// The earliest end of a session or handed-out ID.
    pub(super) fn deadline(&self) -> Option<Instant> {
        let sessions = self.members.iter().map(|member| member.expires);
        let pending = self.pending.iter().map(|(_, until)| *until);
        sessions.chain(pending).min()
    }
}

/// The protocol `member` votes for: the first of `shared` it speaks.
fn vote<'m>(member: &'m Member, shared: &[&str]) -> Option<&'m str> {
    member.protocols().find(|name| shared.contains(name))
}
