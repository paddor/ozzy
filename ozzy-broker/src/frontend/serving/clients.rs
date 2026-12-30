//! The dispatcher that serves clients.

use super::{DispatcherContext, StartupError, error, failure};
use crate::frontend::{Arrivals, sockets::ClientSockets};
use ozzy_runtime::frontend::{ReaderGrants, ReceiveBuffers, Service};
use ozzy_runtime::profiling::Event;

use super::ingress::{Ingress, Source};
use super::publisher::Publisher;
use omq_tokio::{Endpoint, IdentitySocket, Message, MonitorStream, Socket};
use subscribers::Subscribers;

mod subscribers;
pub(in crate::frontend) use subscribers::monitor_capacity;

/// Constructed on the clients' dispatcher after affinity and all binds
/// succeed. The factory owns bounded session and routing work here, never
/// partition actors.
#[derive(Debug)]
pub(crate) struct ClientFrontend {
    pub context: DispatcherContext,
    /// Addressed control socket.
    pub peer: IdentitySocket,
    /// Addressed bulk socket for APPENDs and replay.
    pub data: IdentitySocket,
    /// PUB socket for confirmed live consumer records.
    pub reader_pub: Socket,
    /// Monitor of the PUB socket, taken before bind.
    monitor: MonitorStream,
    /// What the PUB socket admits; held topics are checked against it.
    grants: ReaderGrants,
    /// Every endpoint the control socket binds.
    endpoints: Vec<Endpoint>,
    /// Where to record the control socket's connections, for the admin owner.
    arrivals: Option<Arrivals>,
}

impl ClientFrontend {
    pub(in crate::frontend) fn new(
        context: DispatcherContext,
        sockets: &ClientSockets,
        monitor: MonitorStream,
        grants: ReaderGrants,
        endpoints: Vec<Endpoint>,
    ) -> Self {
        Self {
            context,
            peer: sockets.peer.clone(),
            data: sockets.data.clone(),
            reader_pub: sockets.reader.clone(),
            monitor,
            grants,
            endpoints,
            arrivals: None,
        }
    }

    /// Record the control socket's connections in `arrivals` while serving.
    pub(crate) fn record_arrivals(&mut self, arrivals: Arrivals) {
        self.arrivals = Some(arrivals);
    }

    /// Serve clients until shutdown: admit PEER input on both lanes, publish
    /// live records, revoke reader topics whose subscription ended, and
    /// progress replies. The service owns no partition authority. Input
    /// rejection drops this attempt; native record retry identity remains with
    /// the sender. Accounting failures stop the broker; connection changes
    /// resynchronize from the socket's ready connection set.
    pub(crate) async fn serve(
        mut self,
        mut service: Service,
        buffers: ReceiveBuffers,
    ) -> Result<(), StartupError> {
        self.context.check(&service, &buffers, &self.endpoints)?;
        self.context.ready()?;
        let service = &mut service;
        let shutdown = &self.context.shutdown;
        let mut control = Ingress::new(&self.peer, Source::Control, &self.context, &buffers);
        control.arrivals = self.arrivals.as_ref();
        let mut data = Ingress::new(&self.data, Source::Bulk, &self.context, &buffers);
        let mut publisher = Publisher::new(&self.reader_pub, Event::ReaderPublicationSendWait);
        let mut subscribers = Subscribers::new(&self.reader_pub, &self.grants, self.monitor);
        let outbound = |message: &Message| {
            if records(message) {
                &self.data
            } else {
                &self.peer
            }
        };
        loop {
            // Process lifecycle changes before dequeuing native input. Once
            // received, admit synchronously before observing another cutover.
            cut_over(service, &mut control, &mut data, &mut subscribers).await?;
            publisher.publish(service)?;
            tokio::select! {
                () = shutdown.closed() => return Ok(()),
                changed = control.changed() => changed?,
                message = control.socket.recv_with_receipt(None) => {
                    control.receive(service, message.map_err(failure)?).await?;
                }
                changed = data.changed() => changed?,
                message = data.socket.recv_with_receipt(None) => {
                    data.receive(service, message.map_err(failure)?).await?;
                }
                () = service.admission().policy_change() => {}
                () = publisher.ready() => publisher.retry()?,
                watched = subscribers.next() => subscribers.turn(watched).await?,
                Some(lane) = control.paused.writable() => {
                    control.retry(lane, service)?;
                }
                Some(lane) = data.paused.writable() => {
                    data.retry(lane, service)?;
                }
                result = service.progress_with(
                    |message| ozzy_runtime::transport::try_send_peer(outbound(&message), message),
                    |probe| {
                        let socket = outbound(&probe).clone();
                        Box::pin(async move {
                            ozzy_runtime::transport::wait_send_peer(&socket, &probe).await;
                        })
                    },
                ) => {
                    if !shutdown.is_closed() {
                        result.map_err(failure)?;
                    }
                },
            }
        }
    }
}

/// Close the connections of clients whose rights changed, then track what
/// both lanes are connected to.
async fn cut_over(
    service: &mut Service,
    control: &mut Ingress<'_>,
    data: &mut Ingress<'_>,
    subscribers: &mut Subscribers<'_>,
) -> Result<(), StartupError> {
    if service.admission().policy_changed() {
        let changed = service.apply_policy();
        subscribers.cut(&changed).await?;
        control.recheck(&changed).await?;
        data.recheck(&changed).await?;
    }
    control.prepare(service).await?;
    data.prepare(service).await
}

/// Whether `message` carries records, which leave on the bulk socket.
fn records(message: &Message) -> bool {
    let header = message.part_slice(1);
    header.is_some_and(|header| header.get(5) == Some(&(ozzy_proto::Opcode::Records as u8)))
}
