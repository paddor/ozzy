use super::*;
use crate::frontend::tests::{buffers, limits, local, stopping};
use bytes::Bytes;
use omq_tokio::{Context, Options, SocketType};
use ozzy_proto::Envelope;

const BROKER: NodeId = stopping::PUBLISHER;
const REPAIR: NodeId = NodeId::from_bytes([100; 16]);

/// What `sender` says of a partition here, over the connection `from`.
fn message(from: NodeId, sender: NodeId, opcode: Opcode) -> Message {
    let about = stopping::publication();
    let metadata = about.part_bytes(2).unwrap();
    let envelope = Envelope {
        opcode,
        response: false,
        request_id: None,
        sender,
        session: Some(ozzy_proto::LinkSessionId::from_bytes([2; 16])),
    };
    let limits = ozzy_proto::EnvelopeLimits::default();
    let header = envelope.encode_header(metadata.len(), 0, limits).unwrap();
    Message::multipart([
        Bytes::copy_from_slice(from.as_bytes()),
        Bytes::copy_from_slice(&header),
        metadata,
        Bytes::new(),
    ])
}

/// Repair has connections of its own, so that it cannot hold up the control
/// between two brokers.
#[test]
fn only_repair_comes_over_a_repair_connection_and_only_from_its_broker() {
    let (service, _queue) = stopping::service();
    let options = Options::default().identity(Bytes::copy_from_slice(local().as_bytes()));
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    let runtime = runtime.unwrap();
    let _entered = runtime.enter();
    let context = DispatcherContext {
        local: local(),
        shutdown: crate::signal::CloseSignal::default(),
        omq: Context::new(),
        limits: limits(),
        security: None,
        ready: None,
        #[cfg(feature = "simulation")]
        cut: crate::serving::CutPeers::default(),
    };
    let socket = context.omq.socket(SocketType::Peer, options);
    let socket = socket.identity_routing().unwrap();
    let group = stopping::group();
    let routes = FollowerRoutes {
        incoming: BTreeMap::from([(REPAIR, (BROKER, 0))]),
        local: BTreeMap::from([(group, 0)]),
        ..FollowerRoutes::default()
    };
    let buffers = buffers();
    let ingress = Ingress::new(&socket, Source::Brokers(&routes), &context, &buffers);
    let route = |from, sender, opcode| {
        let action = ingress.route(&service, message(from, sender, opcode));
        let action = action.unwrap()?;
        Some(NodeId::from_bytes(
            action.part_slice(0).unwrap().try_into().unwrap(),
        ))
    };
    for repair in [Opcode::PrepareFlow, Opcode::Ops, Opcode::SnapshotChunk] {
        assert_eq!(route(REPAIR, BROKER, repair), Some(BROKER));
        assert_eq!(route(BROKER, BROKER, repair), None, "{repair:?}");
        assert_eq!(route(REPAIR, local(), repair), None, "{repair:?}");
    }
    assert_eq!(route(BROKER, BROKER, Opcode::Commit), Some(BROKER));
    assert_eq!(route(REPAIR, BROKER, Opcode::Commit), None);
}
