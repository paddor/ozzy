//! Client-side routing hints, fenced by link session and watch identity.

use std::collections::BTreeSet;
use std::sync::Arc;

use ozzy_proto::{
    GroupId, LinkSessionId, NodeId,
    directory::{RouteState, Snapshot},
};

use super::TopicMetadata;

/// A foreign group, malformed snapshot, or conflicting view.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum RouteHintError {
    /// The route does not belong to the topic's partition as configured.
    #[error("invalid routing hint")]
    Invalid,
    /// The notification names another partition than its watch.
    #[error("stale routing watch")]
    Stale,
    /// A snapshot is not exactly the watched partition, or equal views disagree.
    #[error("conflicting routing observation")]
    Conflict,
}

/// What one broker reported about one partition on one watch. Hints never
/// prove a leader or confirm an APPEND; the destination actor checks both.
#[derive(Debug)]
pub(crate) struct WatchedRoute {
    topic: Arc<TopicMetadata>,
    group: GroupId,
    route: Option<RouteState>,
    /// Whether a snapshot covers the route and no notice was lost since.
    complete: bool,
}

impl WatchedRoute {
    /// Nothing reported yet. Updates may arrive before the snapshot, which
    /// then cannot replace newer views.
    pub(crate) fn new(topic: Arc<TopicMetadata>, group: GroupId) -> Self {
        Self {
            topic,
            group,
            route: None,
            complete: false,
        }
    }

    /// Install the snapshot, keeping an earlier newer hint.
    pub(crate) fn snapshot(&mut self, snapshot: Snapshot) -> Result<(), RouteHintError> {
        let Ok([mut route]) = <[RouteState; 1]>::try_from(snapshot.routes) else {
            return Err(RouteHintError::Conflict);
        };
        validate_route(&self.topic, &route)?;
        if route.group != self.group {
            return Err(RouteHintError::Conflict);
        }
        if let Some(newer) = &self.route {
            merge(&mut route, newer)?;
        }
        self.route = Some(route);
        self.complete = true;
        Ok(())
    }

    /// Take a validated route without allowing an older or equal conflict.
    pub(crate) fn update(&mut self, route: RouteState) -> Result<(), RouteHintError> {
        validate_route(&self.topic, &route)?;
        if route.group != self.group {
            return Err(RouteHintError::Stale);
        }
        match &mut self.route {
            Some(current) => merge(current, &route),
            none => {
                *none = Some(route);
                Ok(())
            }
        }
    }

    /// The broker dropped a notice: hide the route until a new snapshot.
    pub(crate) fn resync(&mut self) {
        self.complete = false;
    }

    /// Whether the watch needs a snapshot, its first or one after loss.
    pub(crate) fn needs_snapshot(&self) -> bool {
        !self.complete
    }

    /// The broker's current route.
    pub(crate) fn observed(&self) -> Option<&RouteState> {
        self.route.as_ref().filter(|_| self.complete)
    }
}

/// Immutable hints published per partition, at most one per broker; sessions
/// remain caller checks.
#[derive(Clone, Debug, Default)]
pub(crate) struct RouteObservations(Vec<(NodeId, LinkSessionId, RouteState)>);

impl RouteObservations {
    /// These observations with `peer`'s replaced by what it reported on
    /// `session`.
    pub(crate) fn replacing(
        &self,
        peer: NodeId,
        session: LinkSessionId,
        route: Option<&RouteState>,
    ) -> Self {
        Self(
            self.0
                .iter()
                .filter(|(node, _, _)| *node != peer)
                .cloned()
                .chain(route.map(|route| (peer, session, route.clone())))
                .collect(),
        )
    }

    /// Highest view naming a leader, among observations whose session is
    /// still `current`. A newer view with no leader hides it only once a
    /// majority of members report newer views, and so does the leader itself
    /// while it still starts that view. Without a known leader, the highest
    /// view. Conflicting equal-view leaders are rejected.
    pub(crate) fn matching(
        &self,
        mut current: impl FnMut(NodeId, LinkSessionId) -> bool,
    ) -> Result<Option<RouteState>, RouteHintError> {
        select_route(
            self.0
                .iter()
                .filter(|(peer, session, _)| current(*peer, *session))
                .map(|(peer, _, route)| (*peer, route)),
        )
    }
}

fn validate_route(topic: &TopicMetadata, route: &RouteState) -> Result<(), RouteHintError> {
    let partition = topic
        .partition_by_group(route.group)
        .ok_or(RouteHintError::Invalid)?;
    if !route.valid()
        || route.config_epoch != partition.config_epoch
        || route.partition != partition.incarnation
        || route.members.as_ref() != partition.members.as_slice()
    {
        return Err(RouteHintError::Invalid);
    }
    Ok(())
}

/// A copy outside the quorum, such as one in recovery, can report a view no
/// other broker joined. Hints grant nothing, and a replaced leader refuses or
/// stays silent, so only a majority fences a known leader.
fn select_route<'a>(
    routes: impl Iterator<Item = (NodeId, &'a RouteState)>,
) -> Result<Option<RouteState>, RouteHintError> {
    let routes: Vec<_> = routes.collect();
    let newest = routes
        .iter()
        .map(|(_, route)| *route)
        .max_by_key(|route| route.view);
    let Some(led) = routes
        .iter()
        .map(|(_, route)| *route)
        .filter(|route| route.leader.is_some())
        .max_by_key(|route| route.view)
    else {
        return Ok(newest.cloned());
    };
    let ahead = routes
        .iter()
        .filter(|(_, route)| route.view > led.view)
        .map(|(peer, _)| *peer)
        .collect::<BTreeSet<_>>()
        .len();
    let conflict = routes.iter().any(|(_, route)| {
        route.view == led.view && route.leader.is_some() && route.leader != led.leader
    });
    if ahead > led.members.len() / 2 || (conflict && ahead != 0) {
        Ok(newest.cloned())
    } else if conflict {
        Err(RouteHintError::Conflict)
    } else {
        // Its followers can finish the view first. Until the leader does too,
        // it refuses work, and it says so once it takes some.
        let starts = routes
            .iter()
            .any(|(peer, route)| led.leader == Some(*peer) && is_leaderless_at(route, led.view));
        let mut led = led.clone();
        if starts {
            led.leader = None;
        }
        Ok(Some(led))
    }
}

fn is_leaderless_at(route: &RouteState, view: u64) -> bool {
    route.view == view && route.leader.is_none()
}

/// Take `candidate` into `current` unless it is older. A known leader of the
/// same view stays.
fn merge(current: &mut RouteState, candidate: &RouteState) -> Result<(), RouteHintError> {
    if !current.same_identity(candidate) {
        return Err(RouteHintError::Conflict);
    }
    if candidate.view == current.view && candidate.leader != current.leader {
        match (current.leader, candidate.leader) {
            (Some(_), Some(_)) => return Err(RouteHintError::Conflict),
            (None, _) => *current = candidate.clone(),
            (Some(_), None) => {}
        }
    } else if candidate.view > current.view {
        *current = candidate.clone();
    }
    Ok(())
}

#[cfg(test)]
mod tests;
