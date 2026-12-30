use super::*;
use crate::frontend::{followers::Followers, tests::sessions::service_for};
use bytes::Bytes;
use omq_tokio::{Context, Options, SocketType};
use ozzy_runtime::frontend::{ReceiveBuffers, ReceiveStorage};
use std::time::Duration;

const CLIENTS: u8 = 20;
const LINK: NodeId = NodeId::from_bytes([100; 16]);

/// A PEER socket of `node`.
fn peer(context: &Context, node: NodeId) -> IdentitySocket {
    let identity = Bytes::copy_from_slice(node.as_bytes());
    let options = Options::default()
        .identity(identity)
        .router_mandatory(true)
        .linger(Duration::ZERO);
    context
        .socket(SocketType::Peer, options)
        .identity_routing()
        .unwrap()
}

#[tokio::test]
async fn a_brokers_backlog_does_not_wait_for_a_round_of_every_client() {
    let context = Context::new();
    let local = NodeId::from_bytes([9; 16]);
    let server = peer(&context, local);
    let endpoint = server
        .bind(format!("inproc://ingress-{}", NodeId::new()))
        .await
        .unwrap();
    let (mut service, _receivers) = service_for(Some(usize::from(CLIENTS)));
    let routes = FollowerRoutes {
        incoming: BTreeMap::from([(LINK, (NodeId::from_bytes([1; 16]), 0))]),
        ..FollowerRoutes::default()
    };
    let followers = Followers::unconnected(routes);
    let buffers = ReceiveBuffers::new(
        service.envelope_limits(),
        ReceiveStorage::Inproc {
            payload_backing_bytes: 4096,
        },
    )
    .unwrap();
    #[cfg(feature = "simulation")]
    let cut = crate::serving::CutPeers::default();
    let serving = Serving {
        brokers: &BTreeMap::new(),
        followers: &followers,
        buffers: &buffers,
        retry: Duration::from_secs(1),
        #[cfg(feature = "simulation")]
        cut: &cut,
    };
    let shutdown = crate::signal::CloseSignal::default();
    let mut ingress = Ingress::new(&server, true, &shutdown, serving);

    // The broker has as much to say as each client. What they say means
    // nothing: the ingress takes it in and drops it. The broker is first, so
    // that its messages are here before the turns begin.
    let nodes = (20..20 + CLIENTS).map(|id| NodeId::from_bytes([id; 16]));
    let mut senders = Vec::new();
    for node in std::iter::once(LINK).chain(nodes) {
        let sender = peer(&context, node);
        sender.connect(endpoint.clone()).await.unwrap();
        sender
            .wait_connected(1, Duration::from_secs(5))
            .await
            .unwrap();
        for _ in 0..48 {
            let route = Bytes::copy_from_slice(local.as_bytes());
            let message = Message::multipart([route, Bytes::from_static(b"noise")]);
            sender.send(message).await.unwrap();
        }
        senders.push(sender);
    }
    let connected = senders.len();
    server
        .wait_connected(connected, Duration::from_secs(5))
        .await
        .unwrap();

    // The first turns find the broker's connection. Each one then takes 16
    // of its messages, where a round over all connections takes one.
    for _ in 0..5 {
        ingress.prepare(&mut service).await.unwrap();
        let received = server.recv_with_receipt(None).await.unwrap();
        ingress.receive(&mut service, received).await.unwrap();
    }
    let mut left = 0;
    while let Ok((receipt, _)) = server.try_recv_with_receipt(None) {
        left += usize::from(source(&receipt).is_some_and(|(peer, _)| peer == LINK));
    }
    assert_eq!(left, 0, "the broker still waits behind the clients");
}
