//! The lane between the admin owner and the shards. It carries ordinary
//! admin requests and replies, with the admin owner's sequence number as
//! their ID.

use super::{failure, peer};
use crate::StartupError;
use omq_tokio::{Context, Endpoint, IdentitySocket, Message};
use ozzy_proto::admin::{self, Reply, Request};
use ozzy_runtime::OnWake;
use std::{
    collections::BTreeSet,
    future::Future,
    pin::Pin,
    task::{self, Poll},
    time::Duration,
};

/// How long a request waits for the shards.
const ANSWER: Duration = Duration::from_secs(1);
/// The admin owner's identity on the lane.
const ADMIN: &[u8] = b"admin";

/// The admin owner's end of the lane.
#[derive(Debug)]
pub(super) struct Shards {
    socket: IdentitySocket,
    /// Local shard IDs, which can be sparse.
    ids: Vec<u32>,
    /// The ID of the last request. A late answer to an earlier one is
    /// dropped.
    sequence: u64,
}

impl Shards {
    /// The lane of the shards `ids`, and where they connect to it.
    pub(super) fn bind(context: &Context, ids: Vec<u32>) -> Result<(Self, Endpoint), StartupError> {
        let socket = peer(context, ADMIN, 1 << 24);
        // Inproc names are per OMQ context, which brokers in a harness share.
        let name = ozzy_proto::RequestId::new();
        let endpoint = format!("inproc://ozzy-admin-{name}");
        let endpoint = socket.bind(endpoint).map_err(failure)?;
        let shards = Self {
            socket: socket.into_async().identity_routing().map_err(failure)?,
            ids,
            sequence: 0,
        };
        Ok((shards, endpoint))
    }

    /// Every shard's partitions, and how many shards did not answer in time.
    pub(super) async fn partitions(&mut self) -> (Vec<admin::PartitionStatus>, u32) {
        let ids = self.ids.clone();
        let replies = self.ask(&Request::Partitions, &ids).await;
        let missing = ids.len() - replies.len();
        let rows = replies.into_iter().flat_map(|reply| match reply {
            Reply::Partitions(answer) => answer.rows,
            _ => Vec::new(),
        });
        (rows.collect(), missing as u32)
    }

    /// The reply of `shard`, if it answers in time.
    pub(super) async fn one(&mut self, request: &Request, shard: u32) -> Option<Reply> {
        self.ask(request, &[shard]).await.pop()
    }

    /// Ask `shards`, and collect what they reply in time.
    async fn ask(&mut self, request: &Request, shards: &[u32]) -> Vec<Reply> {
        self.sequence += 1;
        let mut replies = Vec::new();
        let Ok(bytes) = admin::encode_request(self.sequence, request) else {
            return replies;
        };
        let query = Message::from(bytes);
        let asked = shards.iter().map(|shard| identity(*shard));
        let asked = asked.filter(|id| self.socket.try_send_to(id, query.clone()).is_ok());
        let mut waiting: BTreeSet<_> = asked.collect();
        let deadline = tokio::time::sleep(ANSWER);
        tokio::pin!(deadline);
        while !waiting.is_empty() {
            let (shard, answer) = tokio::select! {
                () = &mut deadline => break,
                received = self.socket.recv_from() => match received {
                    Ok(received) => received,
                    Err(_) => break,
                },
            };
            let answer = answer.iter().next();
            let answer = answer.map(|bytes| admin::decode_reply(&bytes));
            if let Some(Ok((id, reply))) = answer
                && id == self.sequence
                && waiting.remove(shard.as_ref())
            {
                replies.push(reply);
            }
        }
        replies
    }

    pub(super) async fn close(self) {
        let _ = self.socket.into_inner().close().await;
    }
}

/// A request and its ID; `None` for a malformed one. Fails once the admin
/// owner has gone.
type Query = Result<Option<(u64, Request)>, omq_tokio::Error>;

/// A shard's end of the lane.
#[derive(Debug)]
pub(crate) struct ShardLane {
    socket: IdentitySocket,
    query: OnWake<Pin<Box<dyn Future<Output = Query>>>>,
}

impl ShardLane {
    /// Connect shard `id` to the admin owner's lane.
    pub(crate) fn connect(
        context: &Context,
        hooks: &super::Hooks,
        id: u32,
    ) -> Result<Self, StartupError> {
        let socket = peer(context, &identity(id), 1 << 10);
        socket.connect(hooks.lane.clone()).map_err(failure)?;
        Ok(Self {
            socket: socket.into_async().identity_routing().map_err(failure)?,
            query: OnWake::default(),
        })
    }

    /// The next request.
    pub(crate) fn poll_query(&mut self, cx: &task::Context<'_>) -> Poll<Query> {
        let Self { socket, query } = self;
        query.poll(cx, || {
            let socket = socket.clone_shared();
            Box::pin(async move {
                let (_, query) = socket.recv_with_receipt(None).await?;
                let bytes = query.iter().next();
                Ok(bytes.and_then(|bytes| admin::decode_request(&bytes).ok()))
            })
        })
    }

    /// Answer request `id`. A full lane drops the answer; the admin owner
    /// then counts this shard as missing.
    pub(crate) fn answer(&self, id: u64, reply: &Reply) {
        if let Ok(bytes) = admin::encode_reply(id, reply) {
            let _ = self.socket.try_send_to(ADMIN, Message::from(bytes));
        }
    }
}

/// Routing identity of shard `id` on the lane.
fn identity(id: u32) -> [u8; 5] {
    let [a, b, c, d] = id.to_be_bytes();
    [b's', a, b, c, d]
}
