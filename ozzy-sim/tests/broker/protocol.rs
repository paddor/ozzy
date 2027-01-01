//! Programs of another protocol version beside brokers of this one.

use super::handover::{admins, ask, cluster};
use super::*;
use bytes::Bytes;
use omq_tokio::{Message, Options, SocketType};
use ozzy::admin::{LogLevel, Reply, Request};
use ozzy_proto::{
    Envelope, EnvelopeError, EnvelopeLimits, NodeId, Opcode, RequestId, VERSION, decode_packet,
};

/// Says HELLO as `node` of the next protocol version at `endpoint`, until the
/// broker tells its own version.
async fn refused(cluster: &broker::Cluster, endpoint: &str, node: NodeId) {
    let options = Options::default().identity(ozzy_runtime::transport::peer_identity(node));
    let socket = (cluster.runtime.context()).socket(SocketType::Peer, options);
    socket.connect(endpoint).await.unwrap();
    let connected = socket.wait_connected(1, Duration::from_secs(5)).await;
    connected.unwrap();
    let request = RequestId::new();
    let hello = Envelope {
        opcode: Opcode::Hello,
        response: false,
        request_id: Some(request),
        sender: node,
        session: None,
    };
    let limits = EnvelopeLimits::default();
    let mut header = hello.encode_header(3, 0, limits).unwrap();
    header[4] = VERSION + 1;
    let frames = [
        Bytes::copy_from_slice(&header),
        Bytes::from_static(b"new"),
        Bytes::new(),
    ];
    let broker = loop {
        let connections = socket.connections().await.unwrap();
        if let Some(broker) = connections.into_iter().find(|one| one.peer_info.is_some()) {
            break broker.identity;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    let socket = socket.identity_routing().unwrap();
    let (_, answer) = loop {
        let message = Message::multipart(frames.clone());
        socket.try_send_to(&broker, message).unwrap();
        // A broker drops what comes before it knows the connection, and says
        // HELLO to another broker itself.
        let answer = tokio::time::timeout(Duration::from_millis(50), socket.recv_from());
        if let Ok(answer) = answer.await
            && let (peer, answer) = answer.unwrap()
            && answer.part_slice(0).unwrap()[5] == Opcode::Nack as u8
        {
            break (peer, answer);
        }
    };
    let mut answer = [0, 1, 2].map(|part| answer.part_slice(part).unwrap().to_vec());
    assert_eq!(answer[0][8..24], *request.as_bytes());
    // As the other program sees it: a version that is not its own.
    assert_eq!(answer[0][4], VERSION);
    answer[0][4] = VERSION + 1;
    let seen = decode_packet(&[&answer[0], &answer[1], &answer[2]], limits);
    assert_eq!(seen, Err(EnvelopeError::Major(VERSION + 1)));
    socket.into_inner().close().await.unwrap();
}

/// A client, and a broker in place of one of the three, get an answer that names
/// the version. The log tells of both, and the others work on.
#[tokio::test(flavor = "current_thread")]
async fn programs_of_another_protocol_version_are_refused_and_named() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster().await;
        let endpoints = cluster.configs[0].0.local_broker().unwrap();
        let (clients, brokers) = (
            endpoints.endpoints.peer.clone(),
            endpoints.endpoints.broker_peer.clone().unwrap(),
        );
        let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let gone = cluster.node(2);
        cluster.stop(2).await;
        refused(&cluster, &clients, NodeId::from_bytes([0x77; 16])).await;
        refused(&cluster, &brokers, gone).await;

        let Reply::Logs(logs) = ask(&admins(&cluster).await[0], Request::Logs).await else {
            panic!("no logs");
        };
        for who in ["clients", "another broker"] {
            let expected = format!(
                "refuses {who} of protocol version {}: this broker speaks version {VERSION}",
                VERSION + 1
            );
            let told = |entry: &&ozzy::admin::LogEntry| {
                entry.level == LogLevel::Warn && entry.message == expected
            };
            assert_eq!(logs.iter().filter(told).count(), 1, "{who}: {logs:?}");
        }
        let pending = client.queue(1).await;
        client.confirm(pending).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("the refusals made no bounded progress");
}
