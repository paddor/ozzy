//! A PUB socket that keeps a refused publication until it has space.

use super::{StartupError, error, failure};
use omq_tokio::{Message, Socket, TrySendError};
use ozzy_runtime::frontend::Service;
use ozzy_runtime::profiling::Event;

/// A dispatcher's PUB socket. It keeps at most one publication it refused as
/// full and sends it once it has space. Until then it takes no other, so they
/// stay in the service and hold back the shards behind them. A slow
/// subscriber still loses frames inside OMQ; PEER repairs them.
pub(super) struct Publisher<'a> {
    socket: &'a Socket,
    held: Option<Message>,
    /// Counts each wait for space.
    wait: Event,
}

impl<'a> Publisher<'a> {
    pub(super) fn new(socket: &'a Socket, wait: Event) -> Self {
        Self {
            socket,
            held: None,
            wait,
        }
    }

    /// Send what waits in `service`. The budgets of the shards' ports bound
    /// it.
    pub(super) fn publish(&mut self, service: &mut Service) -> Result<(), StartupError> {
        while self.held.is_none()
            && let Some(message) = service.take_publication()
        {
            self.send(message)?;
        }
        Ok(())
    }

    /// Completes once the socket has space for a publication it refused.
    pub(super) async fn ready(&self) {
        match self.held {
            Some(_) => self.socket.wait_send_ready().await,
            None => std::future::pending().await,
        }
    }

    /// Send the refused publication again.
    pub(super) fn retry(&mut self) -> Result<(), StartupError> {
        let held = self.held.take();
        held.map_or(Ok(()), |message| self.send(message))
    }

    fn send(&mut self, message: Message) -> Result<(), StartupError> {
        match self.socket.try_send(message) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(message)) => {
                ozzy_runtime::profiling::event(self.wait);
                self.held = Some(message);
                Ok(())
            }
            Err(TrySendError::Closed) => Err(error("publication socket closed")),
            Err(TrySendError::Error(error)) => Err(failure(error)),
        }
    }
}
