//! Commands against brokers that say what a test has them say.

use crate::tests::{A, B, C, broker_of, counters, topics};
use omq_tokio::{Message, Options, SocketType};
use ozzy_proto::{
    NodeId,
    admin::{
        Connections, PartitionStatus, Partitions, Reply, Request, decode_request, encode_reply,
    },
};

/// Answer admin requests at `endpoint` with what `says` returns, or not at all
/// where it returns nothing.
pub(super) async fn pretend(
    context: &ozzy::Context,
    endpoint: &str,
    mut says: impl FnMut(Request) -> Option<Reply> + Send + 'static,
) {
    let options = Options::default().identity(endpoint.to_owned());
    let socket = context.socket(SocketType::Peer, options.router_mandatory(true));
    socket.bind(endpoint).await.unwrap();
    let socket = socket.identity_routing().unwrap();
    tokio::spawn(async move {
        while let Ok((asker, message)) = socket.recv_from().await {
            let frame = message.iter().next().unwrap();
            let (id, request) = decode_request(&frame).unwrap();
            if let Some(reply) = says(request) {
                let reply = encode_reply(id, &reply).unwrap();
                socket.try_send_to(&asker, Message::from(reply)).unwrap();
            }
        }
    });
}

/// What broker `id`, which has the partitions `rows`, says to `request`.
pub(super) fn asked(id: NodeId, rows: Vec<PartitionStatus>, request: &Request) -> Reply {
    match request {
        Request::Broker => broker_of(id),
        Request::Counters => counters(1_000, 1),
        Request::Partitions => Reply::Partitions(Partitions {
            uptime_ms: 1_000,
            topics: 0,
            missing_shards: 0,
            replacing: false,
            rows,
        }),
        Request::Connections => Reply::Connections(Connections {
            brokers: [A, B, C].map(|id| (id, true)).to_vec(),
            clients: 0,
            clock_paused: false,
            clock_offsets: Vec::new(),
        }),
        Request::Devices => Reply::Devices(Vec::new()),
        Request::Logs => Reply::Logs(Vec::new()),
        Request::Topics => topics(&[]),
        other => Reply::Error(format!("unexpected request {other:?}")),
    }
}
