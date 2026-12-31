//! The groups owner's end of the connection workers' group requests. Each
//! comes in over an OMQ inproc ROUTER as the Kafka request's bytes, the
//! client's address, and its user name. Its answer goes back framed, or
//! empty when the request closes the connection. A request whose client is
//! gone is dropped. The owner keeps the groups, as [`Groups::run`] does,
//! between the requests.

use super::Groups;
use super::permitted::Permitted;
use crate::api::{self, Api, Header, Refused, error, sentinel};
use crate::cluster::Brokers;
use crate::coordinator::Client;
use crate::deleting::{self, OffsetDelete};
use crate::listing::{self, List};
use crate::membership::{self, Find, Found, Heartbeat, Join, Leave, Sync};
use crate::offsets::{self, Commit};
use crate::rights::Rights;
use crate::transactions::Transactions;
use crate::users::Directory;
use crate::wire::{Reader, Writer};
use bytes::Bytes;
use futures::future::{AbortHandle, Abortable};
use futures::{StreamExt, stream::FuturesUnordered};
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType, TrySendError};
use ozzy::{Context, MessageId, NodeId};
use std::{collections::BTreeMap, convert::Infallible, pin::pin, time::Duration};
use tokio::time::Instant;

/// Requests taken from the socket at once.
const BATCH: usize = 64;

/// Bounds of the group requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// Groups one request may name.
    pub request_topics: usize,
    /// Partitions one request may name.
    pub request_partitions: usize,
    /// Requests answered at once, over every worker: as many as the
    /// workers' connections may have unanswered.
    pub answering: usize,
    /// Requests each worker may have unanswered, which the socket queues
    /// toward it.
    pub per_worker: usize,
    /// How long a `FindCoordinator` waits for a partition without a known
    /// leader.
    pub leader_wait: Duration,
}

/// The groups owner's socket, bound where the workers connect.
#[derive(Debug)]
pub struct Bound {
    socket: Socket,
    /// Where workers connect.
    pub endpoint: Endpoint,
}

impl Bound {
    /// Bind a socket of its own in `context`'s inproc namespace for
    /// workers with `bounds.per_worker` requests unanswered each.
    ///
    /// # Errors
    ///
    /// Fails when OMQ cannot bind it.
    pub async fn new(context: &Context, bounds: Bounds) -> Result<Self, omq_tokio::Error> {
        let queued = u32::try_from(bounds.per_worker).unwrap_or(u32::MAX);
        let options = Options::default()
            .send_hwm(queued)
            .recv_hwm(queued)
            .router_mandatory(true)
            .linger(Duration::ZERO);
        let socket = context.socket(SocketType::Router, options);
        let endpoint = format!("inproc://ozzy-kafka-groups-{}", MessageId::new());
        let endpoint = socket.bind(endpoint).await?;
        Ok(Self { socket, endpoint })
    }
}

/// Answers group requests from the groups of one gateway.
#[derive(Debug)]
pub struct Answering<'g> {
    groups: &'g Groups,
    /// Without a transactions topic, none.
    transactions: Option<&'g Transactions>,
    brokers: &'g Brokers,
    /// Where to look users up; without it the network is trusted.
    users: Option<Directory>,
    bound: Bound,
    bounds: Bounds,
}

impl<'g> Answering<'g> {
    /// Answer from the groups and transactions the requests that come to
    /// `bound`, and tell clients of other coordinators from `brokers`. Clients are those of
    /// `users`, or everybody without it.
    pub const fn new(
        (groups, transactions): (&'g Groups, Option<&'g Transactions>),
        brokers: &'g Brokers,
        users: Option<Directory>,
        bound: Bound,
        bounds: Bounds,
    ) -> Self {
        Self {
            groups,
            transactions,
            brokers,
            users,
            bound,
            bounds,
        }
    }

    /// Keep the groups and transactions, and answer their requests, until the
    /// future is dropped.
    pub async fn serve(&self) -> Infallible {
        let mut run = pin!(self.run());
        let mut answering = FuturesUnordered::new();
        // What ends each request before it is answered.
        let mut running = BTreeMap::new();
        let mut received = Vec::with_capacity(BATCH);
        // Answers whose worker's queue was full, to send once it has room.
        let mut unsent = Vec::new();
        let (socket, bounds) = (self.bound.socket.clone(), self.bounds);
        loop {
            // The workers tell of a request given up before they send the
            // next, so no more than the bound come, and at the bound only
            // the end of one can.
            let taking = answering.len() <= bounds.answering;
            // The groups go last: once every request that came is answered
            // or waits, the records they made go to the writer together,
            // which wakes the SDK's owner once rather than once for each.
            tokio::select! {
                biased;
                Some(answered) = answering.next() => {
                    if let Ok((asker, answer)) = answered {
                        running.remove(&asker);
                        let (worker, id) = asker;
                        let answer = Message::multipart([worker, id, answer]);
                        send(&socket, answer, &mut unsent);
                    }
                }
                () = socket.wait_send_ready(), if !unsent.is_empty() => {
                    for answered in std::mem::take(&mut unsent) {
                        send(&socket, answered, &mut unsent);
                    }
                }
                taken = socket.recv_many_into(BATCH, &mut received), if taking => {
                    if taken.is_err() {
                        // Closed: the gateway stops.
                        std::future::pending::<()>().await;
                    }
                    for message in received.drain(..) {
                        match Asked::read(&message) {
                            Some(Asked::Request(asker, request)) => {
                                let (end, ended) = AbortHandle::new_pair();
                                running.insert(asker.clone(), end);
                                let answer = async { (asker, self.answer(request).await) };
                                answering.push(Abortable::new(answer, ended));
                            }
                            Some(Asked::GivenUp(asker)) => {
                                if let Some(end) = running.remove(&asker) {
                                    end.abort();
                                }
                            }
                            None => {}
                        }
                    }
                }
                never = &mut run => match never {},
            }
        }
    }

    async fn run(&self) -> Infallible {
        match self.transactions {
            Some(transactions) => tokio::select! {
                never = self.groups.run() => never,
                never = transactions.run() => never,
            },
            None => self.groups.run().await,
        }
    }

    /// The framed answer to a request, empty if it closes the connection.
    async fn answer(&self, [peer, user, request]: [Bytes; 3]) -> Bytes {
        let text = |part| std::str::from_utf8(part).unwrap_or_default();
        let answer = match self.rights(text(&user)) {
            Some(rights) => {
                let client = Sender {
                    peer: text(&peer),
                    groups: Permitted::new(self.groups, self.transactions, rights),
                };
                self.respond(&request, &client).await.unwrap_or_default()
            }
            // Its connection closes too.
            None => Vec::new(),
        };
        Bytes::from(answer)
    }

    /// What the user called `user` may do now, if it still is one.
    fn rights(&self, user: &str) -> Option<Rights> {
        match &self.users {
            Some(users) => users.rights(user),
            None => Some(Rights::Trusted),
        }
    }

    /// The framed answer to `request` from `sender`.
    async fn respond(&self, request: &[u8], sender: &Sender<'_>) -> Result<Vec<u8>, Refused> {
        let mut reader = Reader::new(request);
        let header = Header::read(&mut reader)?;
        let mut answer = Vec::new();
        let mut writer = api::begin(&mut answer, header.correlation, header.tagged_answer());
        match header.api {
            Api::FindCoordinator
            | Api::JoinGroup
            | Api::Heartbeat
            | Api::LeaveGroup
            | Api::SyncGroup => {
                let member = self.member(&header, &mut reader, &mut writer, sender);
                member.await?;
            }
            Api::InitProducerId | Api::AddPartitionsToTxn | Api::AddOffsetsToTxn | Api::EndTxn => {
                let (transactions, rights) = sender.groups.transactions();
                let transactions = transactions.ok_or(Refused::Close)?;
                let most = self.bounds.request_partitions;
                let body = (&mut reader, &mut writer);
                (transactions.answer(&header, body, rights, most)).await?;
            }
            _ => {
                let stored = self.stored(&header, &mut reader, &mut writer, &sender.groups);
                stored.await?;
            }
        }
        api::seal(&mut answer);
        Ok(answer)
    }

    /// Answer a request about a group's members, whose body `reader`
    /// stands at.
    async fn member(
        &self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        writer: &mut Writer<'_>,
        sender: &Sender<'_>,
    ) -> Result<(), Refused> {
        let (groups, bounds, version) = (&sender.groups, self.bounds, header.version);
        match header.api {
            Api::FindCoordinator => {
                let asked = Find::read(reader, version, bounds.request_topics)?;
                // As Metadata does, a coordinator without a known leader
                // gets a short wait for one: on error 15 Sarama sleeps 2 s
                // for Kafka's own offsets topic.
                let deadline = Instant::now() + bounds.leader_wait;
                let mut found = Vec::with_capacity(asked.keys.len());
                for key in &asked.keys {
                    let node = groups.coordinator(asked.key_type, key, deadline).await;
                    found.push(self.found(key, node));
                }
                membership::write_find(writer, version, &found);
            }
            Api::JoinGroup => {
                let asked = Join::read(reader, version)?;
                let id = header.client.unwrap_or_default();
                let client = Client {
                    id,
                    host: sender.peer,
                    version,
                };
                let answer = groups.join(&asked, client).await;
                membership::write_join(writer, version, &answer);
            }
            Api::SyncGroup => {
                let answer = groups.sync(&Sync::read(reader, version)?).await;
                membership::write_sync(writer, version, &answer);
            }
            Api::Heartbeat => {
                let code = groups.heartbeat(&Heartbeat::read(reader, version)?);
                membership::write_heartbeat(writer, version, code);
            }
            Api::LeaveGroup => {
                let asked = Leave::read(reader, version, bounds.request_partitions)?;
                membership::write_leave(writer, version, &groups.leave(&asked));
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }

    /// Answer a request about offsets or about groups, whose body `reader`
    /// stands at.
    async fn stored(
        &self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        writer: &mut Writer<'_>,
        groups: &Permitted<'_>,
    ) -> Result<(), Refused> {
        let (bounds, version) = (self.bounds, header.version);
        let (topics, partitions) = (bounds.request_topics, bounds.request_partitions);
        match header.api {
            Api::OffsetCommit => {
                let asked = Commit::read(reader, version, partitions)?;
                let codes = groups.commit(&asked).await;
                let topics = coded(&asked.topics, |p| p.partition, codes);
                offsets::write_commit(writer, version, &topics);
            }
            Api::TxnOffsetCommit => {
                let (id, asked) = Commit::read_transactional(reader, version, partitions)?;
                let codes = groups.commit_transactional(id, &asked).await;
                let topics = coded(&asked.topics, |p| p.partition, codes);
                offsets::write_transactional(writer, version, &topics);
            }
            Api::OffsetFetch => {
                let asked = offsets::read_fetch(reader, version, partitions)?;
                offsets::write_fetch(writer, version, &groups.fetch(&asked));
            }
            Api::DescribeGroups => {
                let asked = listing::read_describe(reader, version, topics)?;
                listing::write_describe(writer, version, &groups.describe(&asked));
            }
            Api::ListGroups => {
                let (error, listed) = groups.list(&List::read(reader, version, topics)?);
                listing::write_list(writer, version, error, &listed);
            }
            Api::DeleteGroups => {
                let asked = deleting::read_groups(reader, version, topics)?;
                deleting::write_groups(writer, version, &groups.delete(&asked).await);
            }
            Api::OffsetDelete => {
                let asked = OffsetDelete::read(reader, partitions)?;
                let (error, codes) = groups.delete_offsets(&asked).await;
                let asked = if error == error::NONE {
                    &asked.topics[..]
                } else {
                    &[]
                };
                deleting::write_offsets(writer, error, &coded(asked, |p| *p, codes));
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }

    /// The gateway beside `node`, the coordinator of `key`.
    fn found<'a>(&'a self, key: &'a str, node: Result<NodeId, i16>) -> Found<'a> {
        let gateway = node.and_then(|node| {
            let gateway = self.brokers.gateway(node);
            gateway.ok_or(error::COORDINATOR_NOT_AVAILABLE)
        });
        match gateway {
            Ok(gateway) => Found {
                key,
                error: error::NONE,
                node: gateway.id,
                host: &gateway.host,
                port: gateway.port,
            },
            Err(error) => Found {
                key,
                error,
                node: sentinel::NO_NODE,
                host: "",
                port: sentinel::NO_PORT,
            },
        }
    }
}

/// The worker that sent a request, and the ID it gave it.
type Asker = (Bytes, Bytes);

/// What a worker sends.
enum Asked {
    /// The client's address, its user name, and its request.
    Request(Asker, [Bytes; 3]),
    /// The client of this request is gone.
    GivenUp(Asker),
}

impl Asked {
    /// `None` for a message that is neither.
    fn read(message: &Message) -> Option<Self> {
        if let Ok([worker, id]) = message.try_as_parts::<2>() {
            return Some(Self::GivenUp((worker, id)));
        }
        let [worker, id, peer, user, request] = message.try_as_parts::<5>().ok()?;
        Some(Self::Request((worker, id), [peer, user, request]))
    }
}

/// Who sent a group request.
struct Sender<'a> {
    /// Its address, as Kafka names a member's host.
    peer: &'a str,
    /// The groups as far as it may use them.
    groups: Permitted<'a>,
}

/// Send `answered` to its worker. One whose worker's queue is full waits
/// in `unsent`; one whose worker is gone is dropped.
fn send(socket: &Socket, answered: Message, unsent: &mut Vec<Message>) {
    if let Err(TrySendError::Full(answered)) = socket.try_send(answered) {
        unsent.push(answered);
    }
}

/// Each partition of `topics` with its code from `codes`, in order.
fn coded<'a, T>(
    topics: &[(&'a str, Vec<T>)],
    partition: impl Fn(&T) -> i32,
    codes: Vec<i16>,
) -> Vec<(&'a str, Vec<(i32, i16)>)> {
    let mut codes = codes.into_iter();
    let mut code = || codes.next().unwrap_or(error::UNKNOWN_SERVER_ERROR);
    let topic = |(name, given): &(&'a str, Vec<T>)| {
        (
            *name,
            given.iter().map(|p| (partition(p), code())).collect(),
        )
    };
    topics.iter().map(topic).collect()
}
