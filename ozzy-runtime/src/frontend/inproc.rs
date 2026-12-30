//! Broker-local multipart queues. OMQ owns transport and wakeups.

use crate::OnWake;
use omq_tokio::{Context, Message, Options, Socket, SocketType};
use std::{
    future::Future,
    pin::Pin,
    task::{Context as TaskContext, Poll, ready},
};

type Receive = Pin<Box<dyn Future<Output = Result<Message, omq_tokio::Error>> + Send>>;

pub(super) fn pair(
    context: &Context,
    options: Options,
) -> Result<(Socket, Socket), omq_tokio::Error> {
    let router =
        context.blocking_socket(SocketType::Router, options.clone().router_mandatory(true));
    let bound = router.bind(format!(
        "inproc://ozzy-lane-{}",
        ozzy_proto::RequestId::new()
    ))?;
    let dealer = context.blocking_socket(SocketType::Dealer, options);
    dealer.connect(bound)?;
    Ok((dealer.into_async(), router.into_async()))
}

/// The receiving end of a lane. After it ran empty and `poll_ready` waits, it
/// costs one load to look at until something arrives.
pub(super) struct Inbox {
    pub(super) socket: Socket,
    receive: OnWake<Receive>,
    ready: Option<Message>,
}

impl std::fmt::Debug for Inbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inbox")
            .field("socket", &self.socket)
            .field("ready", &self.ready)
            .finish_non_exhaustive()
    }
}

impl Inbox {
    pub(super) fn new(socket: Socket) -> Self {
        Self {
            socket,
            receive: OnWake::default(),
            ready: None,
        }
    }

    pub(super) fn try_recv(&mut self) -> Result<Message, omq_tokio::Error> {
        if let Some(message) = self.ready.take() {
            Ok(message)
        } else if self.receive.waits() {
            Err(omq_tokio::Error::WouldBlock)
        } else {
            self.socket.try_recv()
        }
    }

    /// Whether `try_recv` has a message. A pending lane wakes `cx` for the
    /// next one.
    pub(super) fn poll_ready(
        &mut self,
        cx: &TaskContext<'_>,
    ) -> Poll<Result<(), omq_tokio::Error>> {
        if self.ready.is_none() {
            let socket = &self.socket;
            let received = ready!(self.receive.poll(cx, || {
                let socket = socket.clone_shared();
                Box::pin(async move { socket.recv().await })
            }));
            self.ready = Some(received?);
        }
        Poll::Ready(Ok(()))
    }
}
