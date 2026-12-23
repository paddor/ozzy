//! The dispatcher's sockets: which endpoints they bind, with which options,
//! and whom they admit.

use super::{FrontendPlan, PublicationAdmission, TransportLimits, error, serving};
use crate::StartupError;
use omq_tokio::{Context, Endpoint, IdentitySocket, Socket, SocketType};
use ozzy_proto::NodeId;
use ozzy_runtime::security::BrokerSecurity;

/// Parsed endpoints with the identity and limits of the sockets bound to them.
pub(super) struct Bindings {
    pub(super) local: NodeId,
    pub(super) limits: TransportLimits,
    pub(super) admission: PublicationAdmission,
    pub(super) security: Option<BrokerSecurity>,
    peer: Endpoint,
    data: Endpoint,
    reader: Endpoint,
    follower: Option<Endpoint>,
    /// A second endpoint of the peer, data, and reader sockets, for clients
    /// on this host.
    beside: Option<[Endpoint; 3]>,
}

impl Bindings {
    /// What every bound socket starts from.
    fn options(&self) -> omq_tokio::Options {
        let identity = ozzy_runtime::transport::peer_identity(self.local);
        let options = self.limits.peer().identity(identity);
        match &self.security {
            Some(security) => security.server(options),
            None => options,
        }
    }

    /// Every endpoint the control socket binds.
    pub(super) fn control(&self) -> Vec<Endpoint> {
        let beside = self.beside.iter().map(|[peer, ..]| peer);
        std::iter::once(&self.peer).chain(beside).cloned().collect()
    }

    /// Parse the distinct endpoints a validated plan binds.
    pub(super) fn parse(plan: FrontendPlan<'_>) -> Result<Self, StartupError> {
        let endpoints = plan.endpoints;
        if endpoints.data_peer == endpoints.peer
            || endpoints.data_peer == endpoints.reader_pub
            || endpoints.follower_pub.as_ref() == Some(&endpoints.data_peer)
            || endpoints.peer == endpoints.reader_pub
            || endpoints.follower_pub.as_ref().is_some_and(|endpoint| {
                endpoint == &endpoints.peer || endpoint == &endpoints.reader_pub
            })
        {
            return Err(error("frontend endpoints must be distinct"));
        }
        let parse = |endpoint: &str| {
            endpoint
                .parse()
                .map_err(|failure: omq_tokio::Error| error(failure.to_string()))
        };
        Ok(Self {
            local: plan.local,
            limits: plan.limits,
            admission: plan.admission.clone(),
            security: plan.security.cloned(),
            peer: parse(&endpoints.peer)?,
            data: parse(&endpoints.data_peer)?,
            reader: parse(&endpoints.reader_pub)?,
            follower: endpoints.follower_pub.as_deref().map(parse).transpose()?,
            beside: match &endpoints.local {
                Some(local) => Some([
                    parse(&local.peer)?,
                    parse(&local.data_peer)?,
                    parse(&local.reader_pub)?,
                ]),
                None => None,
            },
        })
    }
}

/// The bound sockets of one broker.
pub(super) struct Sockets {
    pub(super) peer: IdentitySocket,
    pub(super) data: IdentitySocket,
    pub(super) reader: Socket,
    pub(super) follower: Option<Socket>,
}

impl Sockets {
    pub(super) async fn bind(
        context: &Context,
        bindings: Bindings,
    ) -> Result<(Self, serving::Monitors), StartupError> {
        let limits = bindings.limits;
        let options = bindings.options();
        let publications = limits.publications(&options);
        let peer = context
            .socket(SocketType::Peer, options.clone())
            .identity_routing()
            .map_err(|reason| error(reason.to_string()))?;
        let data = context
            .socket(SocketType::Peer, options.clone())
            .identity_routing()
            .map_err(|reason| error(reason.to_string()))?;
        let sockets = Self {
            data,
            peer,
            reader: context.socket(
                SocketType::Pub,
                (publications.clone())
                    .monitor_capacity(serving::monitor_capacity(limits.peers))
                    .subscription_admission(bindings.admission.readers.admission()),
            ),
            follower: bindings.follower.as_ref().map(|_| {
                let followers = bindings.admission.followers.clone();
                // A follower subscribes to every group it may host.
                let admission = move |request: &omq_tokio::SubscriptionRequest<'_>| {
                    (request.peer.identity.as_deref())
                        .and_then(ozzy_runtime::transport::decode_peer_identity)
                        .is_some_and(|node| followers.contains(&node))
                };
                context.socket(
                    SocketType::Pub,
                    publications.subscription_admission(admission),
                )
            }),
        };
        let monitors = serving::Monitors::new(&sockets.reader, sockets.follower.as_ref());
        let result = async {
            sockets.peer.bind(bindings.peer).await?;
            sockets.data.bind(bindings.data).await?;
            sockets.reader.bind(bindings.reader).await?;
            if let Some([peer, data, reader]) = bindings.beside {
                sockets.peer.bind(peer).await?;
                sockets.data.bind(data).await?;
                sockets.reader.bind(reader).await?;
            }
            if let (Some(socket), Some(endpoint)) = (&sockets.follower, bindings.follower) {
                socket.bind(endpoint).await?;
            }
            Ok::<(), omq_tokio::Error>(())
        }
        .await;
        if let Err(failure) = result {
            let _ = sockets.close().await;
            return Err(error(failure.to_string()));
        }
        Ok((sockets, monitors))
    }

    pub(super) async fn close(self) -> Result<(), StartupError> {
        let peer = self.peer.into_inner().close().await;
        let data = self.data.into_inner().close().await;
        let reader = self.reader.close().await;
        let follower = match self.follower {
            Some(socket) => socket.close().await,
            None => Ok(()),
        };
        peer.and(data)
            .and(reader)
            .and(follower)
            .map_err(|failure| error(failure.to_string()))
    }
}
