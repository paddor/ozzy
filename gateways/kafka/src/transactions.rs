//! Kafka transactions.
//!
//! What a transaction's producer sends waits in the transactions topic. Once
//! the transaction is committed, it is written again to the topics it is for,
//! and the offsets it commits count for their groups. So a consumer reads only
//! what was committed, and nothing of a transaction that was aborted ever
//! reaches a topic.
//!
//! Each partition of the transactions topic holds the transactional IDs that
//! hash to it, with all that is said of them and staged for them. The gateway
//! beside a partition's leader coordinates its IDs: it reads the partition into
//! a [`Ledger`], as [`crate::leading`] says, and brings what ended to its
//! topics. Another gateway that takes over goes on where the last one was.

mod answering;
mod copying;
mod held;
pub mod ledger;
pub mod order;
pub mod producer;
pub mod record;
pub mod request;

use crate::api::error;
use crate::leading::{Keeping, Leading};
use crate::writers::Producing;
pub use answering::allowed;
use copying::Copier;
use futures::{StreamExt, stream::FuturesUnordered};
use held::Room;
use ledger::{Asked, Ledger, Limits};
use ozzy::{BrokerLinks, MessageId, NodeId};
use ozzy_io::signal::DataSignal;
use producer::{By, Ended, Init, Producer, Step};
use std::{convert::Infallible, pin::pin, rc::Rc, time::Duration};
use tokio::time::Instant;

/// The topic that holds what transactions are at. Every gateway uses the same.
pub const NAME: &str = ozzy_proto::access::KAFKA_TRANSACTIONS_TOPIC;

/// Transactions brought to their topics at once.
pub const COPIES: usize = 32;

/// Bytes of small transactions held until they are over.
const HELD: usize = 16 << 20;

/// Most bytes of a small transaction. To read a larger one again takes little
/// of its commit.
pub(crate) const SMALL: usize = 256 << 10;

/// How long a transaction that could not be brought to its topics waits before
/// it is tried again.
const RETRY: Duration = Duration::from_secs(1);

/// How a gateway keeps transactions.
#[derive(Debug, Clone)]
pub struct Rules {
    /// Bounds of each partition's IDs.
    pub limits: Limits,
    /// Longest timeout a producer may ask for (`transaction.max.timeout.ms`).
    pub max_timeout: Duration,
    /// How long a request waits for a decision or for the end of the ID's last
    /// transaction, before its producer has to ask again.
    pub wait: Duration,
    /// How the partitions are kept.
    pub keeping: Keeping,
    /// How what was staged is written to its topics.
    pub copying: Producing,
}

/// The transactions of one gateway.
#[derive(Debug)]
pub struct Transactions {
    limits: Limits,
    max_timeout: Duration,
    wait: Duration,
    leading: Leading<Ledger>,
    copier: Copier,
    /// Told of transactions that ended.
    work: Rc<DataSignal>,
}

impl Transactions {
    /// The transactions beside broker `local`, kept by `rules`. Nothing is
    /// served until [`Self::run`] runs.
    pub fn new(links: BrokerLinks, local: NodeId, rules: Rules) -> Self {
        Self {
            limits: rules.limits,
            max_timeout: rules.max_timeout,
            wait: rules.wait,
            leading: Leading::new(links.clone(), local, NAME, rules.keeping),
            copier: Copier::new(links, rules.copying),
            work: Rc::default(),
        }
    }

    /// The broker beside whose gateway the transactional ID `id` is
    /// coordinated, or the Kafka code why none is known by `deadline`.
    pub async fn coordinator_by(&self, id: &str, deadline: Instant) -> Result<NodeId, i16> {
        self.leading.coordinator_by(id, deadline).await
    }

    /// Give `id` a producer whose transactions may take `timeout_ms`, and fence
    /// the one it had. `by` is that one, if it asks itself.
    pub async fn init(&self, id: &str, timeout_ms: i32, by: Option<By>) -> Result<By, i16> {
        let timeout = u64::try_from(timeout_ms).map(Duration::from_millis);
        let fits = |timeout: Duration| !timeout.is_zero() && timeout <= self.max_timeout;
        if !timeout.is_ok_and(fits) {
            return Err(error::INVALID_TRANSACTION_TIMEOUT);
        }
        if id.is_empty() {
            return Err(error::INVALID_REQUEST);
        }
        let mut init = Init {
            timeout_ms,
            by,
            fresh: producer_id(),
            aborted: false,
        };
        self.decide(id, |state, sent| init.step(state, sent))
            .await?
    }

    /// Have the transaction of `by` take the offsets of `group`, or just begin
    /// if it did not yet. Gives a Kafka code.
    pub async fn open(&self, id: &str, by: By, group: Option<&str>) -> i16 {
        let opened = self.decide(id, |state, _| producer::open(state, by, group));
        opened.await.unwrap_or_else(|code| code)
    }

    /// Commit the transaction of `by`, or abort it. Gives a Kafka code.
    pub async fn end(&self, id: &str, by: By, commit: bool) -> i16 {
        let ended = self.decide(id, |state, _| producer::end(state, by, commit));
        ended.await.unwrap_or_else(|code| code)
    }

    /// Take `step` until it comes to an answer, each time after the state of
    /// `id` changed. It gets the state, and the message ID of the last decision
    /// made for it.
    async fn decide<T>(
        &self,
        id: &str,
        mut step: impl FnMut(Option<&Producer>, Option<MessageId>) -> Step<T>,
    ) -> Result<T, i16> {
        let deadline = Instant::now() + self.wait;
        let mut sent = None;
        loop {
            let asked = self
                .leading
                .with(id, |ledger| ledger.ask(id, |state| step(state, sent)))??;
            let told = match asked {
                Asked::Answer(answer) => return Ok(answer),
                Asked::Later(told, decided) => {
                    sent = decided.or(sent);
                    told
                }
            };
            match tokio::time::timeout_at(deadline, told).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err(error::NOT_COORDINATOR),
                // Its producer asks again.
                Err(_) => return Err(error::CONCURRENT_TRANSACTIONS),
            }
        }
    }

    /// Keep the transactions until the future is dropped.
    pub async fn run(&self) -> Infallible {
        let room = Room::new(HELD);
        let make = || Ledger::new(self.limits, self.work.clone(), room.clone());
        let mut run = pin!(self.leading.run(make));
        let mut concluding = FuturesUnordered::new();
        loop {
            let mut take = |number, load, ledger: &mut Ledger| {
                while concluding.len() < COPIES
                    && let Some(ended) = ledger.work()
                {
                    concluding.push(self.conclude(number, load, ended));
                }
            };
            self.work.drain(|| self.leading.each(&mut take));
            tokio::select! {
                never = &mut run => match never {},
                Some(()) = concluding.next() => {}
                () = self.work.ready() => {}
            }
        }
    }

    /// Bring `ended`, of partition `number` that `load` serves, to its topics.
    async fn conclude(&self, number: u32, load: u64, ended: Ended) {
        let serving = || self.leading.at(number, load, |_| ()).is_some();
        let concluded = self.copier.conclude(number, &ended, &serving).await;
        if let Err(failure) = &concluded
            && serving()
        {
            eprintln!(
                "ozzy-kafka: transactional ID {}: transaction not concluded yet: {failure}",
                ended.id
            );
            tokio::time::sleep(RETRY).await;
        }
        self.leading.at(number, load, |ledger| match concluded {
            Ok(committed) => ledger.over(&ended, committed),
            Err(_) => ledger.again(ended),
        });
        self.leading.wake();
    }
}

/// A new ID for an idempotent producer: positive and random, so no two
/// gateways give the same.
pub fn producer_id() -> i64 {
    let id = MessageId::new();
    // The half of a UUIDv7 without its time.
    let mut random = [0; 8];
    random.copy_from_slice(&id.as_bytes()[8..]);
    (i64::from_be_bytes(random) & i64::MAX).max(1)
}
