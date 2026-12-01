//! Consumer group control requests: durable progress, source assignment,
//! membership, inspection, and deletion.

use super::{BrokerLinkError, BrokerLinks, driver};
use ozzy_proto::{NodeId, group, handshake, progress};
use std::time::Duration;

/// A consumer group control request and the reply that answers it.
pub(in crate::replicated) trait GroupRequest {
    /// What the broker answers.
    type Reply;
    /// Whether the request needs group ownership, not only durable progress.
    const GROUPS: bool;
    /// The request as a link command.
    fn body(self) -> driver::Body;
    /// The answer in `reply`, or `None` when the broker answered something else.
    fn reply(reply: driver::Reply) -> Option<Self::Reply>;
}

impl GroupRequest for progress::Request {
    type Reply = progress::Confirmed;
    const GROUPS: bool = false;
    fn body(self) -> driver::Body {
        driver::Body::Progress(self)
    }
    fn reply(reply: driver::Reply) -> Option<Self::Reply> {
        match reply {
            driver::Reply::Progress(confirmed) => Some(confirmed),
            _ => None,
        }
    }
}

impl GroupRequest for group::AssignRequest {
    type Reply = group::AssignReply;
    const GROUPS: bool = true;
    fn body(self) -> driver::Body {
        driver::Body::Assign(self)
    }
    fn reply(reply: driver::Reply) -> Option<Self::Reply> {
        match reply {
            driver::Reply::Assigned(reply) => Some(reply),
            _ => None,
        }
    }
}

impl GroupRequest for group::JoinRequest {
    type Reply = group::JoinReply;
    const GROUPS: bool = true;
    fn body(self) -> driver::Body {
        driver::Body::Join(Box::new(self))
    }
    fn reply(reply: driver::Reply) -> Option<Self::Reply> {
        match reply {
            driver::Reply::Joined(reply) => Some(reply),
            _ => None,
        }
    }
}

impl GroupRequest for group::InspectRequest {
    type Reply = group::Inspection;
    const GROUPS: bool = true;
    fn body(self) -> driver::Body {
        driver::Body::Inspect(Box::new(self))
    }
    fn reply(reply: driver::Reply) -> Option<Self::Reply> {
        match reply {
            driver::Reply::Inspected(reply) => Some(*reply),
            _ => None,
        }
    }
}

impl GroupRequest for group::DeleteRequest {
    type Reply = group::DeleteReply;
    const GROUPS: bool = true;
    fn body(self) -> driver::Body {
        driver::Body::Delete(Box::new(self))
    }
    fn reply(reply: driver::Reply) -> Option<Self::Reply> {
        match reply {
            driver::Reply::Deleted(reply) => Some(reply),
            _ => None,
        }
    }
}

impl BrokerLinks {
    /// Query or advance one assigned source's durable processing cursor. The
    /// source validates the member/epoch and its configured confirmation policy.
    /// Retry uncertain updates cumulatively; transport receipt confirms nothing.
    pub async fn group_progress(
        &self,
        broker: NodeId,
        request: progress::Request,
    ) -> Result<progress::Confirmed, BrokerLinkError> {
        self.group_request_until(broker, request, self.request_deadline())
            .await
    }

    /// Relay one committed coordinator target to its source leader. The source
    /// allocates the epoch and captures the resume cursor; a repeated plan
    /// revision returns the original activation.
    pub async fn group_assign(
        &self,
        broker: NodeId,
        request: group::AssignRequest,
    ) -> Result<group::AssignReply, BrokerLinkError> {
        self.group_request_until(broker, request, self.request_deadline())
            .await
    }

    /// Join, heartbeat, or leave on the group's coordinator leader. The reply
    /// describes committed intent; sources confirm activation separately.
    pub async fn group_join(
        &self,
        broker: NodeId,
        request: group::JoinRequest,
    ) -> Result<group::JoinReply, BrokerLinkError> {
        self.group_request_until(broker, request, self.request_deadline())
            .await
    }

    pub(in crate::replicated) fn require_progress(&self) -> Result<(), BrokerLinkError> {
        if self.0.config.parameters.roles & handshake::CONSUMER == 0
            || self.0.config.parameters.required_capabilities & handshake::OWNER_PROGRESS == 0
        {
            return Err(BrokerLinkError::Configuration);
        }
        Ok(())
    }

    pub(in crate::replicated) fn require_groups(&self) -> Result<(), BrokerLinkError> {
        self.require_progress()?;
        if self.0.config.parameters.required_capabilities & handshake::OWNER_GROUPS == 0 {
            return Err(BrokerLinkError::Configuration);
        }
        Ok(())
    }

    /// Send `request` to `broker` and wait until `deadline` for its answer.
    pub(in crate::replicated) async fn group_request_until<R: GroupRequest>(
        &self,
        broker: NodeId,
        request: R,
        deadline: Duration,
    ) -> Result<R::Reply, BrokerLinkError> {
        if R::GROUPS {
            self.require_groups()?;
        } else {
            self.require_progress()?;
        }
        let reply = self.request_until(broker, request.body(), deadline).await?;
        R::reply(reply).ok_or(BrokerLinkError::Response)
    }
}
