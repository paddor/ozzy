//! Consumer-group inspection, reset, and deletion over shared broker links.
//!
//! A reset revokes every source of a group without members at the revision of
//! its last plan, and moves the group's progress there in the same operation.
//! The next member's plan is newer, so a reset never passes its activation.
//!
//! Deletion first revokes the incarnation on every source at the maximum plan
//! revision, which fences its members' activations and progress, then retires
//! the coordinator image so the name can start a new incarnation. Retrying a
//! failed deletion repeats both steps; each is idempotent.

use super::{
    BrokerLinkError, BrokerLinks, RetryPolicy, TopicRoutes,
    broker_links::LeaderRoute,
    retry::{Backoff, classify},
};
use ozzy_proto::{
    ConsumerGroupId, NodeId, Offset,
    append::Authority,
    group::{self, Start},
    nack::RetryClass,
};
use std::{future::Future, time::Duration};

/// Attempts per broker request across authority changes and backoff refusals.
const ATTEMPTS: u32 = 16;

/// How long a reset waits for members to go. A coordinator answers one that
/// leaves before its plan without that member is confirmed.
const LEAVING: Duration = Duration::from_secs(1);

/// Committed coordinator image of one consumer group. Sources confirm
/// activations separately; targets describe intent only.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GroupInspection {
    /// Group incarnation. A deleted and recreated name has a new one.
    pub group: ConsumerGroupId,
    /// Committed coordinator revision.
    pub revision: u64,
    /// First position of sources without a cursor.
    pub start: Start,
    /// Processing instances in member ID order.
    pub members: Vec<group::InspectedMember>,
    /// Intended ownership in numeric partition order.
    pub targets: Vec<group::InspectedTarget>,
}

impl BrokerLinks {
    /// Read the committed coordinator image of group `name` on `topic`, or
    /// `None` when no group has that name.
    ///
    /// Like the other group calls here, it needs links with the group
    /// capabilities, and asks a partition's leader up to 16 times before it
    /// gives up.
    pub async fn inspect_group(
        &self,
        topic: &str,
        name: &str,
    ) -> Result<Option<GroupInspection>, BrokerLinkError> {
        let routes = self.group_routes(topic, name).await?;
        inspect(&routes, name).await
    }

    /// Have group `name` on `topic` go on from `to`, whatever it processed: on
    /// partition `only`, or on every one. Returns each partition with the
    /// offset its next member starts at, or `None` when no group has that name.
    ///
    /// The group must have no members; one that just left may take a moment to
    /// go. This waits a second for that, and then fails with
    /// [`BrokerLinkError::GroupMembers`]. A failure may leave some partitions
    /// reset; resetting again finishes it.
    pub async fn reset_group(
        &self,
        topic: &str,
        name: &str,
        only: Option<u32>,
        to: Start,
    ) -> Result<Option<Vec<(u32, Offset)>>, BrokerLinkError> {
        let routes = self.group_routes(topic, name).await?;
        let Some(inspection) = unattended(&routes, name).await? else {
            return Ok(None);
        };
        let count = routes.metadata().partition_count() as u32;
        let numbers = only.map_or(0..count, |only| only..only.saturating_add(1));
        let revocation = Revocation {
            group: inspection.group,
            plan_revision: inspection.revision,
            reset: Some(to),
        };
        let mut reset = Vec::with_capacity(numbers.len());
        for number in numbers {
            let reply = revoke(&routes, number, revocation).await?;
            reset.push((number, reply.cursor));
        }
        Ok(Some(reset))
    }

    /// Delete group `name` on `topic` and return the retired incarnation, or
    /// `None` when no group has that name. Its members' activations and
    /// progress are fenced on every source before the name is freed; a later
    /// reader with that name creates a new incarnation without old cursors.
    /// Readers of the retired incarnation stop with a deletion error. After a
    /// failure, delete again: the group may have lost some partitions already.
    pub async fn delete_group(
        &self,
        topic: &str,
        name: &str,
    ) -> Result<Option<ConsumerGroupId>, BrokerLinkError> {
        let routes = self.group_routes(topic, name).await?;
        let Some(inspection) = inspect(&routes, name).await? else {
            return Ok(None);
        };
        let group = inspection.group;
        let metadata = routes.metadata().clone();
        let revocation = Revocation {
            group,
            plan_revision: u64::MAX,
            reset: None,
        };
        for number in 0..metadata.partition_count() as u32 {
            revoke(&routes, number, revocation).await?;
        }
        let coordinator = metadata.coordinator(name).clone();
        // A concurrent deletion may already have retired the incarnation.
        with_leader(
            &routes,
            coordinator.number,
            |authority, leader, deadline| {
                routes.links().group_request_until(
                    leader,
                    group::DeleteRequest {
                        authority,
                        coordinator: coordinator.incarnation,
                        group,
                        name: name.to_owned(),
                    },
                    deadline,
                )
            },
        )
        .await?;
        Ok(Some(group))
    }

    async fn group_routes(&self, topic: &str, name: &str) -> Result<TopicRoutes, BrokerLinkError> {
        if name.is_empty() || name.len() > group::MAX_NAME_BYTES {
            return Err(BrokerLinkError::Configuration);
        }
        self.require_groups()?;
        let metadata = self.topic(topic).await?;
        if metadata.partition_count() == 0 || metadata.partition_count() > group::MAX_PARTITIONS {
            return Err(BrokerLinkError::Configuration);
        }
        self.routes(metadata).await
    }
}

/// Leaves a source of a group without an owner.
#[derive(Clone, Copy, Debug)]
struct Revocation {
    group: ConsumerGroupId,
    plan_revision: u64,
    /// Where the next owner starts, if not at the group's progress.
    reset: Option<Start>,
}

async fn revoke(
    routes: &TopicRoutes,
    number: u32,
    revocation: Revocation,
) -> Result<group::AssignReply, BrokerLinkError> {
    let metadata = routes.metadata();
    let partition = metadata.partition(number);
    let partition = partition.ok_or(BrokerLinkError::Partition(number))?;
    let reply = with_leader(routes, number, |authority, leader, deadline| {
        let request = group::AssignRequest {
            authority,
            partition: partition.incarnation,
            group: revocation.group,
            member: None,
            plan_revision: revocation.plan_revision,
            initial: revocation.reset.unwrap_or_default(),
            reset: revocation.reset.is_some(),
            policy: metadata.policy(),
        };
        routes
            .links()
            .group_request_until(leader, request, deadline)
    })
    .await?;
    if reply.member.is_some() || reply.plan_revision != revocation.plan_revision {
        return Err(BrokerLinkError::Response);
    }
    Ok(reply)
}

/// The image of group `name` once it has no members.
async fn unattended(
    routes: &TopicRoutes,
    name: &str,
) -> Result<Option<GroupInspection>, BrokerLinkError> {
    let clock = routes.links().clock();
    let deadline = clock.now().saturating_add(LEAVING);
    let mut backoff = Backoff::new(RetryPolicy::default());
    loop {
        let inspection = inspect(routes, name).await?;
        let members = inspection.as_ref().map_or(0, |group| group.members.len());
        if members == 0 {
            return Ok(inspection);
        }
        if clock.now() >= deadline {
            return Err(BrokerLinkError::GroupMembers(members));
        }
        backoff.sleep(&clock).await;
    }
}

async fn inspect(
    routes: &TopicRoutes,
    name: &str,
) -> Result<Option<GroupInspection>, BrokerLinkError> {
    let coordinator = routes.metadata().coordinator(name).clone();
    let reply = with_leader(routes, coordinator.number, |authority, leader, deadline| {
        routes.links().group_request_until(
            leader,
            group::InspectRequest {
                authority,
                coordinator: coordinator.incarnation,
                name: name.to_owned(),
            },
            deadline,
        )
    })
    .await?;
    Ok(reply.group.map(|group| GroupInspection {
        group,
        revision: reply.revision,
        start: reply.initial,
        members: reply.members,
        targets: reply.targets,
    }))
}

/// One request to a partition leader, retried across authority changes and
/// backoff refusals. Permanent rejections return at once.
async fn with_leader<T, F, Fut>(
    routes: &TopicRoutes,
    number: u32,
    mut call: F,
) -> Result<T, BrokerLinkError>
where
    F: FnMut(Authority, NodeId, Duration) -> Fut,
    Fut: Future<Output = Result<T, BrokerLinkError>>,
{
    let retry = RetryPolicy::default();
    let clock = routes.links().clock();
    routes.interest(number)?;
    let mut backoff = Backoff::new(retry);
    for attempt in 1..=ATTEMPTS {
        let LeaderRoute { leader, route } = tokio::select! {
            selected = routes.leader(number, retry.response_timeout) => selected?,
            () = clock.until(clock.now().saturating_add(retry.response_timeout)) => continue,
        };
        let deadline = clock.now().saturating_add(retry.response_timeout);
        let error = match routes
            .while_current(number, &route, call(route.authority(), leader, deadline))
            .await
        {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) | Err(error) => error,
        };
        let Some(class) = classify(&error, Some(&route))? else {
            return Err(error);
        };
        if attempt == ATTEMPTS {
            return Err(error);
        }
        if class != RetryClass::AfterBackoff {
            routes.refresh(number)?;
        }
        backoff.sleep(&clock).await;
    }
    Err(BrokerLinkError::Timeout)
}
