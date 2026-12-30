use super::*;
use crate::{ApplicationShards, DevicePools};
use omq_tokio::Message;
use ozzy_proto::{
    Envelope, EnvelopeLimits, GroupId, LinkSessionId, MessageId, Opcode, PartitionIncarnation,
    ProducerId, RequestId, SubscriptionId, append, data::Authority, reader,
};
use ozzy_runtime::{
    dispatch::Class,
    frontend::{
        Binding, Dispatcher, DispatcherLimits, Kind, Placement, Rejection, ReplyLimits,
        RoutingTable,
    },
    replica_transport::QueueLimits,
};
use std::task::Poll;

pub(super) fn target(shard: u32) -> Placement {
    Placement {
        shard,
        group: GroupId::from_bytes([shard as u8 + 10; 16]),
        partition: PartitionIncarnation::from_bytes([shard as u8 + 20; 16]),
    }
}

fn message(binding: Binding, target: Placement, control: bool) -> Message {
    let authority = Authority {
        group_id: target.group,
        config_epoch: 1,
        view: 2,
    };
    let envelope = Envelope {
        opcode: if control {
            Opcode::Subscribe
        } else {
            Opcode::Append
        },
        response: false,
        request_id: Some(RequestId::from_bytes([3; 16])),
        sender: binding.peer,
        session: Some(binding.session),
    };
    let mut metadata = Vec::with_capacity(1024);
    let payload = b"opaque payload".as_slice();
    let header = if control {
        reader::encode_subscribe(
            envelope,
            &reader::Subscribe {
                subscription: reader::Subscription {
                    id: SubscriptionId::from_bytes([5; 16]),
                    generation: 1,
                },
                source: reader::Source {
                    authority,
                    partition: target.partition,
                    owner_epoch: 1,
                },
                start: ozzy_proto::reader::Start::Offset(0),
            },
            &mut metadata,
            EnvelopeLimits::default(),
        )
        .unwrap()
    } else {
        append::encode_append(
            envelope,
            append::Append {
                authority,
                partition: target.partition,
                owner_epoch: 1,
                key: append::AppendKey {
                    producer_id: ProducerId::from_bytes([4; 16]),
                    producer_epoch: 1,
                    first_sequence: 0,
                },
                policy: append::Policy::LocalDurable,
                due_millis: None,
                records: &[append::Record {
                    encoding: ozzy_proto::data::Encoding::Raw,
                    message_id: MessageId::from_bytes([5; 16]),
                    parts: &[payload],
                }],
            },
            &mut metadata,
            append::PreparedPayload {
                encoding: append::PayloadEncoding::Raw,
                encoded_bytes: payload.len(),
            },
            append::DataLimits::default(),
        )
        .unwrap()
    };
    Message::multipart([
        Bytes::copy_from_slice(local().as_bytes()),
        Bytes::copy_from_slice(&header),
        Bytes::from(metadata),
        Bytes::from_static(if control { b"" } else { payload }),
    ])
}

type LaneSetup = (
    u32,
    [ozzy_runtime::frontend::DataSender; 2],
    std::thread::ThreadId,
);

async fn run_shard(
    mut context: crate::ShardContext,
    binding: Binding,
    setup: tokio::sync::mpsc::Sender<LaneSetup>,
    observed: tokio::sync::mpsc::Sender<(u32, Vec<Class>)>,
    release_stalled: Arc<Semaphore>,
) -> Result<(), StartupError> {
    let id = context.plan.id;
    let (data, mut data_rx) = ozzy_runtime::frontend::data_channel(
        &omq_tokio::Context::new(),
        id,
        Kind::Client,
        Class::Data,
        ozzy_runtime::frontend::DataLaneLimits {
            slots: 2,
            maximum_retained_bytes: 4096,
            retained_budget_bytes: 16384,
        },
    )
    .unwrap();
    let (control, mut control_rx) = ozzy_runtime::frontend::data_channel(
        &omq_tokio::Context::new(),
        id,
        Kind::Client,
        Class::Control,
        ozzy_runtime::frontend::DataLaneLimits {
            slots: 1,
            maximum_retained_bytes: 4096,
            retained_budget_bytes: 8192,
        },
    )
    .unwrap();
    setup
        .send((id, [data, control], std::thread::current().id()))
        .await
        .unwrap();
    context.ready()?;
    if id == 0 {
        release_stalled.acquire().await.unwrap().forget();
    }
    let count = if id == 0 { 3 } else { 1 };
    let mut classes = Vec::new();
    for _ in 0..count {
        let work = std::future::poll_fn(|cx| {
            for lane in [&mut control_rx, &mut data_rx] {
                if lane.poll_ready(cx).is_ready() {
                    return Poll::Ready(lane.try_recv().unwrap().unwrap());
                }
            }
            Poll::Pending
        })
        .await;
        assert_eq!(work.binding.session, binding.session);
        classes.push(work.route.class);
        let message = work.message;
        if classes.last() == Some(&Class::Data) {
            assert_eq!(message.part_slice(3), Some(b"opaque payload".as_slice()));
        }
    }
    observed.send((id, classes)).await.unwrap();
    context.shutdown.closed().await;
    Ok(())
}

async fn run_frontend(
    mut frontend: ClientFrontend,
    binding: Binding,
    shard_threads: Vec<std::thread::ThreadId>,
    senders: Vec<(u32, ozzy_runtime::frontend::DataSender)>,
    delivered: oneshot::Sender<usize>,
) -> Result<(), StartupError> {
    assert!(!shard_threads.contains(&std::thread::current().id()));
    let routes = RoutingTable::new(
        &[0, 7],
        &[target(0), target(7)],
        2,
        EnvelopeLimits::default(),
    )
    .unwrap();
    let queue = QueueLimits {
        messages: 2,
        bytes: 8192,
        message_bytes: 4096,
    };
    let mut dispatcher = Dispatcher::new(
        frontend.context.local,
        routes,
        senders,
        DispatcherLimits {
            peers: 1,

            replies: ReplyLimits {
                control: queue,
                data: queue,
            },
        },
    )
    .unwrap();
    dispatcher.bind(binding).unwrap();
    frontend.context.ready()?;
    let mut rejected = 0;
    for _ in 0..5 {
        let message = tokio::select! {
            result = frontend.peer.recv() => result.unwrap(),
            () = frontend.context.shutdown.closed() => return Ok(()),
        };
        // Trusted inproc fixture owns bounded fresh 1 KiB frame buffers.
        // This is not a general charge for network receive allocations.
        if let Err(failure) = dispatcher.dispatch_data(binding.peer, message, 4096) {
            assert!(matches!(
                failure.reason,
                Rejection::Data(ozzy_runtime::frontend::DataPressure::Full { .. })
            ));
            rejected += 1;
        }
    }
    delivered.send(rejected).unwrap();
    frontend.context.shutdown.closed().await;
    Ok(())
}

#[tokio::test]
async fn ordinary_peer_dispatch_preserves_healthy_shard_and_reserved_control_progress() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let plan = plan();
        let (devices, lanes) = DevicePools::start(&plan).unwrap();
        let binding = Binding {
            peer: NodeId::from_bytes([1; 16]),
            session: LinkSessionId::from_bytes([2; 16]),
            kind: Kind::Client,
        };
        let (setup, mut setups) = tokio::sync::mpsc::channel(2);
        let (observed, mut observations) = tokio::sync::mpsc::channel(2);
        let release_stalled = Arc::new(Semaphore::new(0));
        let shards = ApplicationShards::start(&plan, lanes, {
            let release_stalled = release_stalled.clone();
            move |context| {
                run_shard(
                    context,
                    binding,
                    setup.clone(),
                    observed.clone(),
                    release_stalled.clone(),
                )
            }
        })
        .await
        .unwrap();
        let mut senders = Vec::new();
        let mut shard_threads = Vec::new();
        for _ in 0..2 {
            let (id, lanes, thread) = setups.recv().await.unwrap();
            for lane in lanes {
                senders.push((id, lane));
            }
            shard_threads.push(thread);
        }
        let context = Context::new();
        let endpoints = endpoints(false);
        let (delivered, received) = oneshot::channel();
        let frontend = start_on(
            frontend_plan(&plan, &endpoints),
            context.clone(),
            move |frontend| run_frontend(frontend, binding, shard_threads, senders, delivered),
        )
        .await
        .unwrap();
        let sdk = context.socket(
            SocketType::Peer,
            omq_tokio::Options::default()
                .identity(Bytes::copy_from_slice(binding.peer.as_bytes()))
                .router_mandatory(true),
        );
        sdk.connect(&endpoints.peer).await.unwrap();
        sdk.wait_connected(1, Duration::from_secs(5)).await.unwrap();
        for (shard, control) in [(0, false), (0, false), (0, false), (7, false), (0, true)] {
            sdk.send(message(binding, target(shard), control))
                .await
                .unwrap();
        }
        assert_eq!(received.await.unwrap(), 1);
        assert_eq!(observations.recv().await.unwrap(), (7, vec![Class::Data]));
        release_stalled.add_permits(1);
        assert_eq!(
            observations.recv().await.unwrap(),
            (0, vec![Class::Control, Class::Data, Class::Data])
        );
        sdk.close().await.unwrap();
        frontend.shutdown().await.unwrap();
        shards.shutdown().await.unwrap();
        devices.shutdown().await;
    })
    .await
    .expect("shared broker frontend stalled");
}
