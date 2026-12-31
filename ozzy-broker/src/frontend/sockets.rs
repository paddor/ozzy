//! The sockets of the dispatchers: which endpoints they bind, with which
//! options, and whom they admit.

use super::{FrontendPlan, TransportLimits, error};
use crate::StartupError;
use omq_tokio::{Context, Endpoint, IdentitySocket, MonitorStream, Socket, SocketType};
use ozzy_proto::NodeId;
use ozzy_runtime::{frontend::ReaderGrants, security::BrokerSecurity};
use std::collections::BTreeSet;

/// What every socket that one dispatcher binds starts from.
#[derive(Clone)]
pub(super) struct Base {
    pub(super) local: NodeId,
    pub(super) limits: TransportLimits,
    pub(super) security: Option<BrokerSecurity>,
}

impl Base {
    fn options(&self) -> omq_tokio::Options {
        let identity = ozzy_runtime::transport::peer_identity(self.local);
        let options = self.limits.peer().identity(identity);
        match &self.security {
            Some(security) => security.server(options),
            None => options,
        }
    }

    fn peer(&self, context: &Context) -> Result<IdentitySocket, StartupError> {
        let socket = context.socket(SocketType::Peer, self.options());
        let socket = socket.identity_routing();
        socket.map_err(|reason| error(reason.to_string()))
    }
}

/// Endpoints of the sockets that clients connect to.
pub(super) struct ClientBindings {
    pub(super) base: Base,
    /// Which live topics each client may subscribe to.
    pub(super) grants: ReaderGrants,
    /// The control, data, and reader socket.
    main: [Endpoint; 3],
    /// A second endpoint of each, for clients on this host.
    beside: Option<[Endpoint; 3]>,
}

/// Endpoints of the sockets that the other brokers connect to.
pub(super) struct BrokerBindings {
    pub(super) base: Base,
    /// Brokers that may follow this one's canonical stream.
    followers: BTreeSet<NodeId>,
    pub(super) peer: Endpoint,
    follower: Endpoint,
}

/// Parse the endpoints a validated plan binds, which must be distinct. The
/// other brokers have none in a deployment of one.
pub(super) fn parse(
    plan: FrontendPlan<'_>,
) -> Result<(ClientBindings, Option<BrokerBindings>), StartupError> {
    let endpoints = plan.endpoints;
    let clients = [&endpoints.peer, &endpoints.data_peer, &endpoints.reader_pub];
    let brokers = (endpoints.broker_peer.as_ref()).zip(endpoints.follower_pub.as_ref());
    let all = clients
        .into_iter()
        .chain(brokers.into_iter().flat_map(<[_; 2]>::from));
    let mut used = BTreeSet::new();
    if !all.into_iter().all(|endpoint| used.insert(endpoint)) {
        return Err(error("frontend endpoints must be distinct"));
    }
    let base = |limits, security| Base {
        local: plan.local,
        limits,
        security,
    };
    let clients = ClientBindings {
        base: base(plan.limits, plan.security.cloned()),
        grants: plan.admission.readers.clone(),
        main: parsed(clients)?,
        beside: match &endpoints.local {
            Some(local) => Some(parsed([&local.peer, &local.data_peer, &local.reader_pub])?),
            None => None,
        },
    };
    let Some((peer, follower)) = brokers else {
        return Ok((clients, None));
    };
    let [peer, follower] = parsed([peer, follower])?;
    let security = plan.security.cloned();
    let security = security.map(BrokerSecurity::without_clients);
    let brokers = BrokerBindings {
        base: base(plan.broker_limits, security),
        followers: plan.admission.followers.clone(),
        peer,
        follower,
    };
    Ok((clients, Some(brokers)))
}

fn parsed<const N: usize>(endpoints: [&String; N]) -> Result<[Endpoint; N], StartupError> {
    let mut parsed = Vec::with_capacity(N);
    for endpoint in endpoints {
        let endpoint = endpoint.parse();
        parsed.push(endpoint.map_err(|reason: omq_tokio::Error| error(reason.to_string()))?);
    }
    parsed.try_into().map_err(|_| error("missing endpoint"))
}

/// The bound sockets that serve clients.
pub(super) struct ClientSockets {
    pub(super) peer: IdentitySocket,
    pub(super) data: IdentitySocket,
    pub(super) reader: Socket,
}

impl ClientBindings {
    /// Every endpoint the control socket binds.
    pub(super) fn control(&self) -> Vec<Endpoint> {
        let beside = self.beside.iter().map(|[peer, ..]| peer);
        std::iter::once(&self.main[0])
            .chain(beside)
            .cloned()
            .collect()
    }

    /// Bind all of them, with a monitor of the reader socket that sees every
    /// connection.
    pub(super) async fn bind(
        self,
        context: &Context,
    ) -> Result<(ClientSockets, MonitorStream), StartupError> {
        let limits = self.base.limits;
        let publications = limits.publications(&self.base.options());
        let sockets = ClientSockets {
            peer: self.base.peer(context)?,
            data: self.base.peer(context)?,
            reader: context.socket(
                SocketType::Pub,
                publications
                    .monitor_capacity(super::serving::monitor_capacity(limits.peers))
                    .subscription_admission(self.grants.admission()),
            ),
        };
        let monitor = sockets.reader.monitor();
        let bind = async |[peer, data, reader]: [Endpoint; 3]| {
            sockets.peer.bind(peer).await?;
            sockets.data.bind(data).await?;
            sockets.reader.bind(reader).await.map(drop)
        };
        let mut bound = bind(self.main).await;
        if let (Ok(()), Some(beside)) = (&bound, self.beside) {
            bound = bind(beside).await;
        }
        if let Err(failure) = bound {
            let _ = sockets.close().await;
            return Err(error(failure.to_string()));
        }
        Ok((sockets, monitor))
    }
}

impl ClientSockets {
    pub(super) async fn close(self) -> Result<(), StartupError> {
        close([self.peer.into_inner(), self.data.into_inner(), self.reader]).await
    }
}

/// The bound sockets that serve the other brokers.
pub(super) struct BrokerSockets {
    pub(super) peer: IdentitySocket,
    pub(super) follower: Socket,
}

impl BrokerBindings {
    /// Bind both, with a monitor of the follower socket that sees every
    /// connection.
    pub(super) async fn bind(
        self,
        context: &Context,
    ) -> Result<(BrokerSockets, MonitorStream), StartupError> {
        let publications = self.base.limits.publications(&self.base.options());
        let followers = self.followers;
        // A follower subscribes to every group it may host.
        let admission = move |request: &omq_tokio::SubscriptionRequest<'_>| {
            (request.peer.identity.as_deref())
                .and_then(ozzy_runtime::transport::decode_peer_identity)
                .is_some_and(|node| followers.contains(&node))
        };
        let publications = publications.subscription_admission(admission);
        let sockets = BrokerSockets {
            peer: self.base.peer(context)?,
            follower: context.socket(SocketType::Pub, publications),
        };
        let monitor = sockets.follower.monitor();
        let bound = async {
            sockets.peer.bind(self.peer).await?;
            sockets.follower.bind(self.follower).await
        };
        if let Err(failure) = bound.await {
            let _ = sockets.close().await;
            return Err(error(failure.to_string()));
        }
        Ok((sockets, monitor))
    }
}

impl BrokerSockets {
    pub(super) async fn close(self) -> Result<(), StartupError> {
        close([self.peer.into_inner(), self.follower]).await
    }
}

/// Close all of `sockets`, and tell of the first failure.
async fn close<const N: usize>(sockets: [Socket; N]) -> Result<(), StartupError> {
    let mut result = Ok(());
    for socket in sockets {
        let closed = socket.close().await;
        result = result.and(closed);
    }
    result.map_err(|failure| error(failure.to_string()))
}
