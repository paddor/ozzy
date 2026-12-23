//! Principals for the admin console: the list, and the requests that set
//! and remove one. All go through the catalog owner and answer beside the
//! other requests.

use super::topics::send;
use crate::{catalog::PrincipalError, serving::LogRuntime};
use omq_tokio::{Identity, IdentitySocket};
use ozzy_proto::{access::Principal, admin::Reply};
use ozzy_runtime::profiling;

/// The admin owner's way to the principals.
#[derive(Debug)]
pub(super) struct PrincipalAdmin {
    runtime: LogRuntime,
    /// The admin endpoint, to reply when a request ends.
    replies: IdentitySocket,
}

impl PrincipalAdmin {
    pub(super) const fn new(runtime: LogRuntime, replies: IdentitySocket) -> Self {
        Self { runtime, replies }
    }

    /// List every principal for request `id` of `peer`.
    pub(super) fn list(&self, peer: Identity, id: u64) {
        let rows = self.runtime.principals();
        self.answer(peer, id, "list principals".into(), async {
            rows.await.map(Reply::Principals)
        });
    }

    /// Set `principal` in place of version `replaces`.
    pub(super) fn set(&self, peer: Identity, id: u64, principal: Principal, replaces: Option<u64>) {
        let action = format!("set principal {}", principal.name);
        let set = self.runtime.set_principal(principal, replaces);
        self.answer(peer, id, action.clone(), async move {
            set.await?;
            profiling::log(profiling::Level::Info, &format!("admin: {action}"));
            Ok(Reply::PrincipalSet)
        });
    }

    /// Remove version `replaces` of the principal called `name`.
    pub(super) fn remove(&self, peer: Identity, id: u64, name: String, replaces: u64) {
        let action = format!("remove principal {name}");
        let removed = self.runtime.remove_principal(name, replaces);
        self.answer(peer, id, action.clone(), async move {
            removed.await?;
            profiling::log(profiling::Level::Info, &format!("admin: {action}"));
            Ok(Reply::PrincipalRemoved)
        });
    }

    fn answer(
        &self,
        peer: Identity,
        id: u64,
        action: String,
        reply: impl Future<Output = Result<Reply, PrincipalError>> + Send + 'static,
    ) {
        let replies = self.replies.clone();
        tokio::spawn(async move {
            let reply = reply.await;
            let reply = reply.unwrap_or_else(|error| Reply::Error(format!("{action}: {error}")));
            send(&replies, &peer, id, &reply);
        });
    }
}
