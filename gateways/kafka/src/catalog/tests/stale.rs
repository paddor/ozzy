//! Topics deleted by their name while the broker still lists earlier ones that
//! had it.

use super::*;
use crate::topics::Uuid;
use omq_tokio::{IdentitySocket, Message, Options, SocketType};
use ozzy_proto::{
    TopicId,
    admin::{decode_request, encode_reply},
};

/// A broker that lists `events` under the first of `ids`, and under the next
/// one once it was told to delete that.
struct Behind {
    socket: IdentitySocket,
    ids: Vec<u8>,
    deleted: Vec<u8>,
}

impl Behind {
    async fn answer(&mut self) {
        let (peer, message) = self.socket.recv_from().await.unwrap();
        let (id, request) = decode_request(&message.iter().next().unwrap()).unwrap();
        let listed = self.ids.get(self.deleted.len()).copied();
        let reply = match request {
            Request::Version => Reply::version(),
            Request::Topics => {
                let events =
                    listed.map(|id| row("events", id, TopicOrigin::Created, TopicState::Ready, 1));
                Reply::Topics(Topics {
                    rows: events.into_iter().collect(),
                    ..topics()
                })
            }
            Request::DeleteTopic(topic) => {
                assert_eq!(listed.map(|id| TopicId::from_bytes([id; 16])), Some(topic));
                self.deleted.extend(listed);
                // Only the last one is still there.
                let live = self.deleted.len() == self.ids.len();
                Reply::TopicDeleted { live }
            }
            other => panic!("not asked for: {other:?}"),
        };
        let reply = Message::from(encode_reply(id, &reply).unwrap());
        self.socket.try_send_to(&peer, reply).unwrap();
    }
}

/// Delete `asked` from a broker that lists `events` with each of `ids` in turn,
/// of which the last lives. The IDs it was told to delete, and the answer.
async fn delete(ids: &[u8], asked: (Option<&str>, Uuid)) -> (Vec<u8>, Deleted) {
    let context = ozzy::Context::default();
    let options = Options::default().identity(bytes::Bytes::from_static(b"behind"));
    let socket = context.socket(SocketType::Peer, options);
    let endpoint = format!("inproc://behind-{}", uuid::Uuid::now_v7());
    socket.bind(&endpoint).await.unwrap();
    let mut broker = Behind {
        socket: socket.identity_routing().unwrap(),
        ids: ids.to_vec(),
        deleted: Vec::new(),
    };
    let admin = Admin::connect(&context, endpoint.as_str()).await.unwrap();
    let catalog = Catalog::new(Vec::new(), Some(admin), class());
    let (name, id) = asked;
    let request = Delete {
        topics: vec![Deletable { name, id }],
        timeout_ms: 10_000,
    };
    let mut deleted = tokio::select! {
        deleted = catalog.delete(&request, &Rights::Trusted) => deleted,
        () = async { loop { broker.answer().await } } => unreachable!(),
    };
    (broker.deleted, deleted.pop().unwrap())
}

#[tokio::test(flavor = "current_thread")]
async fn a_name_deletes_the_topic_that_has_it_now() {
    let (asked, answer) = delete(&[1, 2], (Some("events"), [0; 16])).await;
    assert_eq!(asked, [1, 2]);
    assert_eq!((answer.error, answer.id), (error::NONE, [2; 16]));

    // An ID means that topic, and nothing is left to do for a deleted one.
    let (asked, answer) = delete(&[1, 2], (None, [1; 16])).await;
    assert_eq!(asked, [1]);
    assert_eq!((answer.error, answer.id), (error::NONE, [1; 16]));

    // A name that always has another topic by then is given up.
    let (asked, answer) = delete(&[1, 2, 3, 4], (Some("events"), [0; 16])).await;
    assert_eq!(asked, [1, 2, 3]);
    assert_eq!(answer.error, error::REQUEST_TIMED_OUT);
}
