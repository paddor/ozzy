//! Ordinary receive and transport lifecycle. Partition work stays on shards.

use super::{DispatcherContext, FollowerRoutes, StartupError, error};
use ozzy_runtime::frontend::{DataPressure, ReceiveBuffers, ReceiveError, Rejection, Service};

mod brokers;
mod clients;
mod ingress;
mod publisher;
pub(crate) use brokers::{BrokerFrontend, RemoteBrokers};
pub(crate) use clients::ClientFrontend;
pub(super) use clients::monitor_capacity;

impl DispatcherContext {
    /// Check the service's identity, and that `buffers` fit the transport of
    /// every one of `endpoints`, before serving on them.
    fn check<'a>(
        &self,
        service: &Service,
        buffers: &ReceiveBuffers,
        endpoints: impl IntoIterator<Item = &'a omq_tokio::Endpoint>,
    ) -> Result<(), StartupError> {
        if service.local() != self.local {
            return Err(error("invalid serving identity"));
        }
        for endpoint in endpoints {
            buffers
                .check_transport(endpoint, self.limits.message_bytes)
                .map_err(failure)?;
        }
        Ok(())
    }
}

fn fatal(error: &ReceiveError) -> bool {
    matches!(
        error,
        ReceiveError::Setup(_)
            | ReceiveError::DirectoryReply(_)
            | ReceiveError::Dispatch(Rejection::Data(
                DataPressure::Closed | DataPressure::Charge | DataPressure::Invalid
            ))
    )
}

fn failure(reason: impl std::fmt::Display) -> StartupError {
    error(reason.to_string())
}
