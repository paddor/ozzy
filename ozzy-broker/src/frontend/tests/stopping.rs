//! The dispatcher and the shards stop at the same moment.

use super::{
    dispatch::target,
    sessions::{REPLICA, profile, source},
    *,
};
use omq_tokio::Message;
use ozzy_proto::{Envelope, LinkSessionId, Opcode, data::DataLimits, handshake};
use ozzy_replication::{Commit, Configuration, Digest, Prefix, wire};
use ozzy_runtime::{dispatch::Class, frontend, replica_transport::QueueLimits};
use std::num::NonZeroU64;

const PUBLISHER: NodeId = NodeId::from_bytes([1; 16]);

/// A shard that is done first closes its queues. What another broker still
/// publishes is no failure of this one then.
#[tokio::test]
async fn an_orderly_stop_is_no_failure_when_a_shard_is_done_first() {
    let rounds = async {
        // The dispatcher takes ready work in any order, the stop included.
        for _ in 0..16 {
            stop_with_publications().await;
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(20), rounds).await;
    ended.expect("stopping a dispatcher made no bounded progress");
}

/// A service that knows one other broker, and the queue of a shard that takes
/// what it publishes.
fn service() -> (frontend::Service, frontend::DataReceiver) {
    let limits = frontend::DataLaneLimits {
        slots: 64,
        maximum_retained_bytes: 4096,
        retained_budget_bytes: 1 << 20,
    };
    let kind = frontend::Kind::Broker;
    let (lane, queue) =
        frontend::data_channel(&Context::new(), 0, kind, Class::Data, limits).unwrap();
    let envelope = DataLimits::default().envelope;
    let routes = frontend::RoutingTable::new(&[0], &[target(0)], 1, envelope).unwrap();
    let replies = QueueLimits {
        messages: 8,
        bytes: 8192,
        message_bytes: 4096,
    };
    let limits = frontend::DispatcherLimits {
        peers: 1,
        replies: frontend::ReplyLimits {
            control: replies,
            data: replies,
        },
    };
    let dispatcher = frontend::Dispatcher::new(local(), routes, vec![(0, lane)], limits).unwrap();
    let access = [frontend::Access {
        peer: PUBLISHER,
        kind,
    }];
    let ids = frontend::LinkIds::deterministic(NonZeroU64::new(9).unwrap());
    let own = profile(handshake::OWNER | REPLICA);
    let service = frontend::Service::new(dispatcher, own, &access, ids).unwrap();
    (service, queue)
}

fn publication() -> Message {
    let group = target(0).group;
    let members = [1, 8, 9].map(|id| NodeId::from_bytes([id; 16]));
    let configuration = Configuration::new(group, 1, Digest::from_bytes([6; 32]), members).unwrap();
    // The dispatcher reads only the group; the partition checks the rest.
    let commit = wire::Control::Commit(Commit {
        scope: configuration.scope(),
        committed: Prefix::GENESIS,
    });
    let mut metadata = [0; 120];
    let session = LinkSessionId::from_bytes([2; 16]);
    wire::encode_control(PUBLISHER, session, commit, &mut metadata).unwrap();
    let envelope = Envelope {
        opcode: Opcode::PreparePub,
        response: false,
        request_id: None,
        sender: PUBLISHER,
        session: None,
    };
    let limits = DataLimits::default().envelope;
    let header = envelope.encode_header(metadata.len(), 0, limits).unwrap();
    Message::multipart([
        Bytes::copy_from_slice(group.as_bytes()),
        Bytes::copy_from_slice(&header),
        Bytes::copy_from_slice(&metadata),
        Bytes::new(),
    ])
}

/// Answer the handshakes of the broker until `socket` closes.
async fn link(socket: Socket) {
    let mut sessions = source(1, handshake::OWNER | REPLICA);
    let to_broker = |frames| {
        let prefix = Bytes::copy_from_slice(local().as_bytes());
        Message::with_prefix(prefix, Message::multipart(frames))
    };
    let hello = sessions.start(local()).unwrap();
    socket.send(to_broker(hello)).await.unwrap();
    while let Ok(message) = socket.recv().await {
        let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
        let packet = ozzy_proto::decode_packet(&frames, DataLimits::default().envelope).unwrap();
        // Heartbeats and handshakes that crossed are not for this test.
        if let Ok(handled) = sessions.receive(local(), packet)
            && let Some(reply) = handled.reply
        {
            socket.send(to_broker(reply)).await.unwrap();
        }
    }
}

async fn stop_with_publications() {
    let omq = Context::new();
    let endpoints = endpoints(false);
    let endpoint = format!("inproc://{}-published", ozzy_proto::RequestId::new());
    let mut remote = crate::RemoteBrokers::default();
    let unused = format!("inproc://{}-unused", ozzy_proto::RequestId::new());
    remote.control.insert(PUBLISHER, unused.parse().unwrap());
    let publications = &mut remote.followers.publications;
    publications.insert(PUBLISHER, endpoint.parse().unwrap());
    let options = omq_tokio::Options::default().linger(Duration::ZERO);
    let publisher = omq.socket(SocketType::Pub, options.clone());
    publisher.bind(&endpoint).await.unwrap();

    let (arrived, first) = oneshot::channel();
    let (sent, waiting) = oneshot::channel();
    let plan = plan();
    let started = start_on(
        frontend_plan(&plan, &endpoints),
        omq.clone(),
        move |context| async move {
            let (service, mut queue) = service();
            let storage = frontend::ReceiveStorage::Inproc {
                payload_backing_bytes: 4096,
            };
            let limits = DataLimits::default().envelope;
            let buffers = frontend::ReceiveBuffers::new(limits, storage).unwrap();
            let stop = context.shutdown.clone();
            let retry = Duration::from_millis(10);
            let mut serving = Box::pin(context.serve(service, remote, buffers, retry));
            tokio::select! {
                ready = std::future::poll_fn(|cx| queue.poll_ready(cx)) => ready.unwrap(),
                ended = &mut serving => panic!("the dispatcher stopped early: {ended:?}"),
            }
            arrived.send(()).unwrap();
            waiting.await.unwrap();
            stop.close();
            drop(queue);
            serving.await
        },
    );
    let frontend = started.await.unwrap();
    let identity = Bytes::copy_from_slice(PUBLISHER.as_bytes());
    let peer = omq.socket(SocketType::Peer, options.identity(identity));
    peer.connect(&endpoints.peer).await.unwrap();
    let connected = peer.wait_connected(1, Duration::from_secs(5)).await;
    connected.unwrap();
    let publish = async {
        loop {
            publisher.send(publication()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        first = first => first.unwrap(),
        () = link(peer.clone()) => panic!("the broker closed the link"),
        () = publish => {}
    }
    for _ in 0..8 {
        publisher.send(publication()).await.unwrap();
    }
    sent.send(()).unwrap();
    frontend.shutdown().await.unwrap();
    peer.close().await.unwrap();
    publisher.close().await.unwrap();
}
