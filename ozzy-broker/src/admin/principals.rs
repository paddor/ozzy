//! Principals for the admin console: the list, and the requests that set
//! and remove one. All go through the catalog owner and answer beside the
//! other requests.

use super::{access::Asker, send};
use crate::{catalog::PrincipalError, serving::LogRuntime};
use omq_tokio::IdentitySocket;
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

    /// List every principal for `asker`.
    pub(super) fn list(&self, asker: Asker) {
        let rows = self.runtime.principals();
        self.answer(asker, "list principals".into(), async {
            rows.await.map(Reply::Principals)
        });
    }

    /// Set `principal` in place of version `replaces`.
    pub(super) fn set(&self, asker: Asker, principal: Principal, replaces: Option<u64>) {
        let name = principal.name.clone();
        let set = self.runtime.set_principal(principal, replaces);
        let done = format!("{} set principal {name}", asker.caller);
        self.answer(asker, format!("set principal {name}"), async move {
            set.await?;
            profiling::log(profiling::Level::Info, &done);
            Ok(Reply::PrincipalSet)
        });
    }

    /// Remove version `replaces` of the principal called `name`.
    pub(super) fn remove(&self, asker: Asker, name: String, replaces: u64) {
        let action = format!("remove principal {name}");
        let done = format!("{} removed principal {name}", asker.caller);
        let removed = self.runtime.remove_principal(name, replaces);
        self.answer(asker, action, async move {
            removed.await?;
            profiling::log(profiling::Level::Info, &done);
            Ok(Reply::PrincipalRemoved)
        });
    }

    /// Remove every principal.
    pub(super) fn reset(&self, asker: Asker) {
        let done = format!("{} removed every principal", asker.caller);
        let reset = self.runtime.reset_principals();
        self.answer(asker, "reset principals".into(), async move {
            reset.await?;
            profiling::log(profiling::Level::Info, &done);
            Ok(Reply::PrincipalsReset)
        });
    }

    fn answer(
        &self,
        asker: Asker,
        action: String,
        reply: impl Future<Output = Result<Reply, PrincipalError>> + Send + 'static,
    ) {
        let replies = self.replies.clone();
        tokio::spawn(async move {
            let reply = reply.await;
            let reply = reply
                .unwrap_or_else(|error| Reply::refused(error.kind(), format!("{action}: {error}")));
            send(&replies, &asker, &reply);
        });
    }
}
