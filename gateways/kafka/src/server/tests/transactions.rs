//! Kafka transactions through the listener, on real brokers.

use super::groups::offsets::commit_of;
use super::groups::{OPEN, declare, fresh, group_limits, keeping, serve_grouped, with_own_topics};
use super::produce::{sample, stored};
use super::topics::{administrable, beside};
use super::*;
use crate::api::tests::{advertised_with_groups, with_transactions as with_apis};
use crate::batch::Producer;
use crate::batch::tests::{Sent, encode};
use crate::groups::Groups;
use crate::membership;
use crate::offsets::tests::transactional_request;
use crate::offsets::{Commit, FetchGroup};
use crate::produce::tests::Asked;
use crate::record as stored_record;
use crate::transactions::ledger;
use crate::transactions::order::after;
use crate::transactions::producer::By;
use crate::transactions::record::{self, Decision, Idle, Staged, What};
use crate::transactions::request::tests::{end_body, init_answer, init_body, offsets_body};
use crate::transactions::request::tests::{partitions_body, reads_codes};
use crate::transactions::{Rules, Transactions};
use crate::wire::Writer;
use bytes::Bytes;
use ozzy::{MessageId, RecordInput, SharedTopicWriter};
use std::cell::Cell;

const ID: &str = "payments-1";
const GROUP: &str = "payments";

/// Codes after which a client asks again.
const AGAIN: [i16; 3] = [
    error::COORDINATOR_LOAD_IN_PROGRESS,
    error::COORDINATOR_NOT_AVAILABLE,
    error::CONCURRENT_TRANSACTIONS,
];

fn rules(producing: Producing) -> Rules {
    let mut keeping = keeping();
    keeping.sweep = Duration::from_millis(100);
    Rules {
        limits: ledger::Limits {
            ids: 100,
            idle: Duration::from_hours(1),
            retention_bytes: 8 * 1024 * 1024,
        },
        max_timeout: Duration::from_mins(15),
        wait: Duration::from_secs(5),
        keeping,
        copying: producing,
    }
}

fn producing() -> Producing {
    Producing {
        writer: SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS),
        retry: RetryPolicy::default(),
        partitions: 8,
        wait: Duration::from_secs(20),
        batch_bytes: 32 * 1024,
        batch_records: 64,
        decoded_bytes: 1024 * 1024,
    }
}

/// Brokers with the topics that transactions need.
pub(super) async fn brokers(mode: DeploymentMode) -> ozzy_sim::broker::Cluster {
    with_own_topics(mode, &[(GROUPS, 2), (TRANSACTIONS, 2)]).await
}

/// A broker with those topics, where others can be created and grow.
async fn growable() -> ozzy_sim::broker::Cluster {
    let brokers = ozzy_sim::broker::Cluster::configured(DeploymentMode::Single, None, |config| {
        declare(config, &[(GROUPS, 2), (TRANSACTIONS, 2)]);
        administrable(config, None);
    });
    let brokers = brokers.await;
    brokers.brokers[0].ready().await.unwrap();
    brokers
}

/// The transactions of a gateway beside broker 0 that just started.
pub(super) fn new(fixture: &Fixture) -> Transactions {
    let node = fixture.brokers.node(0);
    Transactions::new(fixture.links.clone(), node, rules(producing()))
}

/// Run `test` against a gateway that just started beside broker 0.
async fn with_transactions(fixture: &Fixture, test: impl AsyncFnOnce(SocketAddr)) {
    let groups = fresh(fixture);
    let transactions = new(fixture);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let bounded = tokio::time::timeout(Duration::from_secs(60), test(address));
    let workers = vec![(listener, &fixture.cluster)];
    let kept = (&groups, Some(&transactions));
    tokio::select! {
        never = serve_grouped(fixture, workers, kept, OPEN, Limits::default()) => match never {},
        finished = bounded => finished.expect("the gateway made no bounded progress"),
    }
}

/// A transactional producer with its connection.
struct Transactional {
    client: Client,
    by: By,
    /// The next sequence of partitions 0 and 1.
    next: [i32; 2],
}

impl Transactional {
    async fn new(address: SocketAddr) -> Self {
        let mut client = Client::connect(address).await;
        let by = client.start(ID, None).await.unwrap();
        Self {
            client,
            by,
            next: [0; 2],
        }
    }

    /// Have the transaction take partitions 0 and 1 of the test topic.
    async fn add(&mut self) -> Vec<i16> {
        let by = (ID, self.by);
        let topics = [(TOPIC, vec![0, 1])];
        self.client.add_partitions(by, &topics).await
    }

    /// Send `records` for `partition`.
    async fn send(&mut self, partition: usize, records: &[Sent]) -> (i16, i64) {
        let batch = self.batch(partition, records);
        self.next[partition] = after(self.next[partition], records.len());
        self.put(partition, &batch).await
    }

    fn batch(&self, partition: usize, records: &[Sent]) -> Vec<u8> {
        let producer = Producer {
            id: self.by.producer,
            epoch: self.by.epoch,
            sequence: self.next[partition],
        };
        encode(Some(producer), 0x10, 1, records)
    }

    async fn put(&mut self, partition: usize, batch: &[u8]) -> (i16, i64) {
        let partition = i32::try_from(partition).unwrap();
        let topics: [Asked<'_>; 1] = [(TOPIC, vec![(partition, Some(batch))])];
        let settings = (Some(ID), sentinel::ACKS_ALL, 15_000);
        let answer = self.client.produce_with(9, settings, &topics).await;
        (answer[0].1[0].error, answer[0].1[0].base_offset)
    }

    async fn end(&mut self, commit: bool) -> i16 {
        self.client.end(ID, self.by, commit).await
    }

    /// Commit a batch to each of `partitions`, given with its topic and the next
    /// sequence, after `meanwhile`.
    async fn commit_to(&mut self, partitions: &[(&str, i32, i32)], meanwhile: impl AsyncFnOnce()) {
        for &(topic, partition, sequence) in partitions {
            let by = (ID, self.by);
            let added = [(topic, vec![partition])];
            while self.client.add_partitions(by, &added).await != [error::NONE] {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let producer = Producer {
                id: self.by.producer,
                epoch: self.by.epoch,
                sequence,
            };
            let batch = encode(Some(producer), 0x10, 1, &sample("sent"));
            let topics = [(topic, vec![(partition, Some(&batch[..]))])];
            let settings = (Some(ID), sentinel::ACKS_ALL, 15_000);
            // The gateway may not know the topic's leader yet.
            while self.client.produce_with(9, settings, &topics).await[0].1[0].error != error::NONE
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        meanwhile().await;
        assert_eq!(self.end(true).await, error::NONE);
    }
}

impl Client {
    /// The answer to a request of `api` in `version`, asked again while its
    /// `codes` say so.
    async fn coordinated(
        &mut self,
        api: Api,
        version: i16,
        body: impl Fn(&mut Writer<'_>),
        codes: impl Fn(&[u8]) -> Vec<i16>,
    ) -> (Vec<u8>, Vec<i16>) {
        let mut out = Vec::new();
        body(&mut Writer::new(&mut out));
        loop {
            let answer = self.call(api, version, &out).await;
            let codes = codes(&answer);
            if !codes.iter().any(|code| AGAIN.contains(code)) {
                return (answer, codes);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The producer that `InitProducerId` gives `id`, asked by `by`.
    pub(super) async fn start(&mut self, id: &str, by: Option<By>) -> Result<By, i16> {
        let read = |answer: &[u8]| init_answer(&mut Reader::new(answer), 4);
        let body = |writer: &mut Writer<'_>| init_body(writer, 4, Some(id), by);
        let asked = self.coordinated(Api::InitProducerId, 4, body, |answer| vec![read(answer).0]);
        let (code, producer, epoch) = read(&asked.await.0);
        (code == error::NONE)
            .then_some(By { producer, epoch })
            .ok_or(code)
    }

    pub(super) async fn add_partitions(
        &mut self,
        by: (&str, By),
        topics: &[(&str, Vec<i32>)],
    ) -> Vec<i16> {
        let body = |writer: &mut Writer<'_>| partitions_body(writer, 3, by, topics);
        let asked = self.coordinated(Api::AddPartitionsToTxn, 3, body, reads_codes);
        asked.await.1
    }

    pub(super) async fn add_offsets(&mut self, by: (&str, By), group: &str) -> i16 {
        let body = |writer: &mut Writer<'_>| offsets_body(writer, 3, by, group);
        let asked = self.coordinated(Api::AddOffsetsToTxn, 3, body, one_code);
        asked.await.1[0]
    }

    pub(super) async fn end(&mut self, id: &str, by: By, commit: bool) -> i16 {
        let body = |writer: &mut Writer<'_>| end_body(writer, 3, (id, by), commit);
        let asked = self.coordinated(Api::EndTxn, 3, body, one_code);
        asked.await.1[0]
    }

    /// The codes of a `TxnOffsetCommit` of `commit`.
    pub(super) async fn commit_with(&mut self, id: &str, commit: &Commit<'_>) -> Vec<i16> {
        let body = transactional_request(3, id, commit);
        let body = |writer: &mut Writer<'_>| writer.raw(&body);
        let asked = self.coordinated(Api::TxnOffsetCommit, 3, body, reads_codes);
        asked.await.1
    }

    /// The code and offset of partition 0 for [`GROUP`], as a consumer asks
    /// that wants no offsets of open transactions.
    async fn stable(&mut self) -> (i16, i64) {
        let asked = [FetchGroup {
            group: GROUP,
            topics: Some(vec![(TOPIC, vec![0])]),
            stable: true,
        }];
        let body = crate::offsets::tests::fetch_request(8, &asked);
        let answer = self.call(Api::OffsetFetch, 8, &body).await;
        let mut reader = Reader::new(&answer);
        reader.i32().unwrap();
        reader.count(true, 1).unwrap();
        reader.string(true).unwrap();
        reader.count(true, 1).unwrap();
        reader.string(true).unwrap();
        reader.count(true, 1).unwrap();
        reader.i32().unwrap();
        let offset = reader.i64().unwrap();
        reader.i32().unwrap();
        reader.nullable_string(true).unwrap();
        (reader.i16().unwrap(), offset)
    }
}

/// The code of an answer that has nothing else.
fn one_code(answer: &[u8]) -> Vec<i16> {
    vec![i16::from_be_bytes([answer[4], answer[5]])]
}

/// A commit of `offset` for [`GROUP`] in the transaction of `by`.
fn commit_by(by: By, offset: i64) -> Commit<'static> {
    let mut commit = commit_of(GROUP, sentinel::NO_GENERATION, "", offset);
    commit.transaction = Some((by.producer, by.epoch));
    commit
}

/// The records of `reads` in partition `partition`.
fn records(reads: &[super::produce::Read], partition: u32) -> Vec<Sent> {
    let of = reads.iter().filter(|read| read.partition == partition);
    of.map(|read| read.record.clone()).collect()
}

#[tokio::test(flavor = "current_thread")]
async fn a_committed_transaction_appears_whole_and_an_aborted_one_never() {
    let (fixture, _listener) = fixture(brokers(DeploymentMode::Single).await).await;
    with_transactions(&fixture, async |address| {
        let mut producer = Transactional::new(address).await;
        let listed = {
            producer.client.send(&versions_request(3, 1)).await;
            let (_, bytes) = producer.client.answer().await;
            versions_answer(&mut Reader::new(&bytes), 3)
        };
        let expected = with_apis(advertised_with_groups());
        assert_eq!(listed, (error::NONE, expected));
        // Aborted first: nothing of it may ever show.
        assert_eq!(producer.add().await, [error::NONE; 2]);
        let staged = producer.send(0, &sample("aborted")).await;
        assert_eq!(staged, (error::NONE, sentinel::NO_OFFSET));
        assert_eq!(producer.end(false).await, error::NONE);
        assert_eq!(producer.end(false).await, error::NONE, "asked again");
        // Nothing was sent, which is no error.
        assert_eq!(producer.add().await, [error::NONE; 2]);
        assert_eq!(producer.end(true).await, error::NONE);
        // A record outside of transactions, before the committed ones.
        let plain = encode(None, 0, 1, &sample("plain"));
        assert_eq!(producer.add().await, [error::NONE; 2]);
        for tag in ["one", "two"] {
            for partition in [0, 1] {
                let staged = producer.send(partition, &sample(tag)).await;
                assert_eq!(staged, (error::NONE, sentinel::NO_OFFSET));
            }
        }
        // The producer got no answer and sends its last batch again.
        producer.next[1] -= 3;
        let again = producer.send(1, &sample("two")).await;
        assert_eq!(again.0, error::NONE);
        let mut other = Client::connect(address).await;
        assert_eq!(other.append(9, 0, &plain).await, (error::NONE, 0));
        assert_eq!(producer.end(true).await, error::NONE);
        let read = fixture.read(15).await;
        // The answer to the commit came after all of it.
        let latest = [0, 1].map(|partition| (partition, sentinel::LATEST_TIMESTAMP));
        let listed = other.list(6, &[(TOPIC, latest.into())]).await;
        let ends: Vec<_> = listed.iter().map(|listed| listed.offset).collect();
        assert_eq!(ends, [9, 6]);
        let both = [sample("one"), sample("two")].concat();
        let both = stored(1, &both);
        let first = [stored(1, &sample("plain")), both.clone()].concat();
        assert_eq!(records(&read, 0), first);
        assert_eq!(records(&read, 1), both);
        let producer = Producer {
            id: producer.by.producer,
            epoch: producer.by.epoch,
            sequence: 0,
        };
        let ids = read.iter().filter(|read| read.partition == 1);
        let ids: Vec<_> = ids.map(|read| read.id).collect();
        let expected = (0..6).map(|index| stored_record::message_id(producer, index));
        assert_eq!(ids, Vec::from_iter(expected), "a retry finds them by these");
    })
    .await;
    fixture.shutdown().await;
}

/// The gateway holds only small transactions until their commit.
#[tokio::test(flavor = "current_thread")]
async fn a_large_transaction_is_read_again_from_its_topic() {
    let (fixture, _listener) = fixture(brokers(DeploymentMode::Single).await).await;
    with_transactions(&fixture, async |address| {
        let mut producer = Transactional::new(address).await;
        assert_eq!(producer.add().await, [error::NONE; 2]);
        let value = |index| Sent::value(&format!("{index:04}").repeat(200));
        let sent: Vec<_> = (0..crate::transactions::SMALL / 800).map(value).collect();
        for records in sent.chunks(10) {
            for partition in [0, 1] {
                assert_eq!(producer.send(partition, records).await.0, error::NONE);
            }
        }
        assert_eq!(producer.end(true).await, error::NONE);
        let read = fixture.read(2 * sent.len()).await;
        for partition in [0, 1] {
            assert_eq!(records(&read, partition), stored(1, &sent));
        }
    })
    .await;
    fixture.shutdown().await;
}

/// Another gateway deletes, creates, and grows a topic that this one has the
/// routes of, and a writer.
#[tokio::test(flavor = "current_thread")]
async fn a_commit_writes_to_the_topics_that_are_there_by_then() {
    let (fixture, _listener) = fixture(growable().await).await;
    with_transactions(&fixture, async |address| {
        beside(&fixture, 0, async |other| {
            let mut admin = Client::connect(other).await;
            let made = |count| [("events", count, sentinel::NO_REPLICATION, &[][..])];
            let gone = [(Some("events"), [0; 16])];
            admin.create(7, &made(1), false).await;
            let mut producer = Transactional::new(address).await;
            producer.commit_to(&[("events", 0, 0)], async || {}).await;
            assert_eq!(admin.delete(6, &gone).await[0].2, error::NONE);
            admin.create(7, &made(3), false).await;
            producer.commit_to(&[("events", 2, 0)], async || {}).await;
            let latest = vec![(2, sentinel::LATEST_TIMESTAMP)];
            let listed = admin.list(6, &[("events", latest)]).await;
            assert_eq!(listed[0].offset, 3);
            let grown = admin.grow(3, &[("events", 4)], false).await;
            assert_eq!(grown, [error::NONE]);
            producer.commit_to(&[("events", 3, 0)], async || {}).await;
            let latest = vec![(3, sentinel::LATEST_TIMESTAMP)];
            let listed = admin.list(6, &[("events", latest)]).await;
            assert_eq!(listed[0].offset, 3);
            // Deleted before the commit, it is left out.
            let both = [("events", 2, 3), (TOPIC, 0, 0)];
            let deleting = async || {
                assert_eq!(admin.delete(6, &gone).await[0].2, error::NONE);
            };
            producer.commit_to(&both, deleting).await;
            let read = fixture.read(3).await;
            assert_eq!(records(&read, 0), stored(1, &sample("sent")));
        })
        .await;
    })
    .await;
    fixture.shutdown().await;
}

/// What says whose a staged record is takes room in it.
#[tokio::test(flavor = "current_thread")]
async fn a_record_that_fits_a_topic_may_be_too_large_for_a_transaction() {
    let (fixture, _listener) = fixture(brokers(DeploymentMode::Single).await).await;
    with_transactions(&fixture, async |address| {
        let mut producer = Transactional::new(address).await;
        assert_eq!(producer.add().await, [error::NONE; 2]);
        let most = ozzy_sim::client::DATA_LIMITS.max_record_bytes;
        let [fits, large] = [100, 44].map(|spare| [Sent::value(&"v".repeat(most - spare))]);
        let plain = encode(None, 0, 1, &large);
        let mut other = Client::connect(address).await;
        assert_eq!(other.append(9, 0, &plain).await, (error::NONE, 0));
        let refused = producer.batch(0, &large);
        let refused = producer.put(0, &refused).await;
        assert_eq!(refused, (error::MESSAGE_TOO_LARGE, sentinel::NO_OFFSET));
        assert_eq!(producer.send(0, &fits).await.0, error::NONE);
        assert_eq!(producer.end(true).await, error::NONE);
        let expected = [stored(1, &large), stored(1, &fits)].concat();
        assert_eq!(records(&fixture.read(2).await, 0), expected);
    })
    .await;
    fixture.shutdown().await;
}

/// The pattern that Kafka calls exactly-once: a program reads, writes, and
/// commits how far it read, all in one transaction.
#[tokio::test(flavor = "current_thread")]
async fn offsets_count_with_the_transaction_that_commits_them() {
    let (fixture, _listener) = fixture(brokers(DeploymentMode::Single).await).await;
    with_transactions(&fixture, async |address| {
        let mut producer = Transactional::new(address).await;
        let mut group = Client::connect(address).await;
        let plain = commit_of(GROUP, sentinel::NO_GENERATION, "", 3);
        assert_eq!(group.commit(&plain).await, [error::NONE; 2]);
        for (commit, offset, after) in [(false, 5, 3), (true, 7, 7), (true, 9, 9)] {
            assert_eq!(producer.add().await, [error::NONE; 2]);
            let by = (ID, producer.by);
            let added = producer.client.add_offsets(by, GROUP).await;
            assert_eq!(added, error::NONE);
            assert_eq!(producer.send(0, &sample("out")).await.0, error::NONE);
            let before = group.stable().await;
            let given = commit_by(producer.by, offset);
            assert_eq!(group.commit_with(ID, &given).await, [error::NONE; 2]);
            // Open: a consumer that would start from there has to wait.
            let open = group.stable().await;
            assert_eq!(open.0, error::UNSTABLE_OFFSET_COMMIT);
            assert_eq!(group.offsets(GROUP).await.1[0].1, before.1);
            assert_eq!(producer.end(commit).await, error::NONE);
            // The mark is in the groups topic, and its coordinator reads it.
            let mut stable = group.stable().await;
            while stable.0 == error::UNSTABLE_OFFSET_COMMIT {
                tokio::time::sleep(Duration::from_millis(5)).await;
                stable = group.stable().await;
            }
            assert_eq!(stable, (error::NONE, after));
        }
        // A producer that is fenced for the group: a later one has it.
        let old = producer.by;
        producer.by = producer.client.start(ID, None).await.unwrap();
        assert_eq!(producer.add().await, [error::NONE; 2]);
        let by = (ID, producer.by);
        assert_eq!(producer.client.add_offsets(by, GROUP).await, error::NONE);
        assert_eq!(producer.end(true).await, error::NONE);
        loop {
            let late = group.commit_with(ID, &commit_by(old, 1)).await;
            if late == [error::INVALID_PRODUCER_EPOCH; 2] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(group.offsets(GROUP).await.1[0].1, 9);
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_second_producer_with_the_id_fences_the_first() {
    let (fixture, _listener) = fixture(brokers(DeploymentMode::Single).await).await;
    with_transactions(&fixture, async |address| {
        let mut first = Transactional::new(address).await;
        assert_eq!(first.add().await, [error::NONE; 2]);
        assert_eq!(first.send(0, &sample("first")).await.0, error::NONE);
        let mut second = Transactional::new(address).await;
        assert_eq!(second.by.producer, first.by.producer);
        assert!(second.by.epoch > first.by.epoch);
        // Its transaction was aborted.
        assert_eq!(first.end(true).await, error::PRODUCER_FENCED);
        let refused = first.add().await;
        assert_eq!(refused, [error::PRODUCER_FENCED; 2]);
        let raised = first.client.start(ID, Some(first.by)).await;
        assert_eq!(raised, Err(error::PRODUCER_FENCED));
        assert_eq!(second.add().await, [error::NONE; 2]);
        // Whatever it still sends stays out.
        assert_eq!(first.send(0, &sample("late")).await.0, error::NONE);
        assert_eq!(second.send(0, &sample("second")).await.0, error::NONE);
        assert_eq!(second.end(true).await, error::NONE);
        let read = fixture.read(3).await;
        assert_eq!(records(&read, 0), stored(1, &sample("second")));
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn what_does_not_fit_a_transaction_is_refused() {
    let (fixture, _listener) = fixture(brokers(DeploymentMode::Single).await).await;
    with_transactions(&fixture, async |address| {
        let mut producer = Transactional::new(address).await;
        let nothing = producer.end(true).await;
        assert_eq!(nothing, error::INVALID_TXN_STATE);
        let by = (ID, producer.by);
        // The gateways' own topics, for nobody.
        let topics = [(TOPIC, vec![0]), (GROUPS, vec![0])];
        let refused = producer.client.add_partitions(by, &topics).await;
        let expected = [
            error::OPERATION_NOT_ATTEMPTED,
            error::UNKNOWN_TOPIC_OR_PARTITION,
        ];
        assert_eq!(refused, expected);
        let none = producer.client.add_offsets(by, "").await;
        assert_eq!(none, error::INVALID_GROUP_ID);
        // An ID that has no producer, and a timeout nobody gets.
        let unknown = producer.client.end("nobody", producer.by, true).await;
        assert_eq!(unknown, error::INVALID_PRODUCER_ID_MAPPING);
        for timeout in [0, -1, 15 * 60 * 1000 + 1] {
            let mut body = Vec::new();
            let mut writer = Writer::new(&mut body);
            writer.nullable_string(Some(ID), true);
            writer.i32(timeout);
            writer.tags(true);
            let answer = producer.client.call(Api::InitProducerId, 2, &body).await;
            let refused = init_answer(&mut Reader::new(&answer), 2);
            assert_eq!(refused.0, error::INVALID_TRANSACTION_TIMEOUT);
        }
        // A transactional batch in a request that names no ID.
        let batch = producer.batch(0, &sample("odd"));
        let odd = producer.client.append(9, 0, &batch).await;
        assert_eq!(odd, (error::INVALID_TXN_STATE, sentinel::NO_OFFSET));
        // The topic of the transactions is not there for clients.
        let named = producer.client.metadata(9, Some(&[TRANSACTIONS])).await;
        assert_eq!(named.topics[0].error, error::UNKNOWN_TOPIC_OR_PARTITION);
    })
    .await;
    fixture.shutdown().await;
}

/// Write to `topic` what a gateway wrote that is gone.
pub(super) async fn left(
    fixture: &Fixture,
    topic: &str,
    number: u32,
    records: Vec<(MessageId, Vec<Bytes>)>,
) {
    let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
    let retry = RetryPolicy::default();
    let writer = SharedTopicWriter::open(&fixture.links, topic, config, retry);
    let mut writer = writer.await.unwrap();
    for (id, parts) in records {
        let input = RecordInput::multipart(id, parts);
        let sent = writer.send_to_partition(input, number).await.unwrap();
        sent.confirmed().await.unwrap();
    }
}

const fn numbered(by: By, sequence: i32) -> Producer {
    Producer {
        id: by.producer,
        epoch: by.epoch,
        sequence,
    }
}

/// Decision `number` about [`ID`], as a record of the transactions topic.
fn decision(number: u64, what: What) -> (MessageId, Vec<Bytes>) {
    let time = crate::leading::wall();
    let decision = Decision { number, time, what };
    (MessageId::new(), vec![record::decision(ID, &decision)])
}

/// The parts of a record of `value-SEQUENCE`.
fn valued(sequence: i32) -> Vec<Bytes> {
    let sent = Sent::value(&format!("value-{sequence}"));
    let batch = encode(None, 0, 1, &[sent]);
    let mut decoded = Vec::new();
    let batches = crate::batch::batches(&batch).unwrap();
    let read = batches[0].read_all(&mut decoded, 4096).unwrap();
    stored_record::owned_parts(&read[0]).into_iter().collect()
}

/// That record, sent by `by` in a transaction for partition `to` of a topic.
fn staged(by: By, to: (&str, i32), sequence: i32) -> (MessageId, Vec<Bytes>) {
    let header = record::staged(&Staged {
        id: ID,
        producer: numbered(by, sequence),
        topic: to.0,
        partition: to.1,
    });
    let parts = std::iter::once(header).chain(valued(sequence));
    (MessageId::new(), parts.collect())
}

/// The producer of a transaction that another gateway left behind.
const LEFT: By = By {
    producer: 77,
    epoch: 0,
};

/// Leave behind what [`LEFT`] sent in a transaction for partition `to` of a
/// topic, and its commit.
async fn left_committed(fixture: &Fixture, to: (&str, i32), sequences: &[i32]) {
    let metadata = fixture.links.topic(TRANSACTIONS).await.unwrap();
    let begun = [
        decision(1, What::Idle(Idle::new(LEFT.producer, 60_000))),
        decision(2, What::Open { group: None }),
    ];
    let sent = sequences.iter().map(|sequence| staged(LEFT, to, *sequence));
    let end = What::End {
        commit: true,
        epoch: LEFT.epoch,
    };
    let records = begun.into_iter().chain(sent).chain([decision(3, end)]);
    let number = metadata.coordinator(ID).number;
    left(fixture, TRANSACTIONS, number, records.collect()).await;
}

/// A broker may hear that a topic grew later than the one the producer sent to.
#[tokio::test(flavor = "current_thread")]
async fn a_commit_waits_for_a_partition_that_its_broker_does_not_know() {
    let (fixture, _listener) = fixture(growable().await).await;
    beside(&fixture, 0, async |other| {
        let mut admin = Client::connect(other).await;
        let created = [("events", 1, sentinel::NO_REPLICATION, &[][..])];
        admin.create(7, &created, false).await;
        left_committed(&fixture, ("events", 1), &[0, 1]).await;
        with_transactions(&fixture, async |address| {
            let mut client = Client::connect(address).await;
            // By then the gateway looked for the partition.
            client.start("another", None).await.unwrap();
            let grown = admin.grow(3, &[("events", 2)], false).await;
            assert_eq!(grown, [error::NONE]);
            assert_eq!(client.end(ID, LEFT, true).await, error::NONE);
            let latest = vec![(1, sentinel::LATEST_TIMESTAMP)];
            let listed = admin.list(6, &[("events", latest)]).await;
            assert_eq!(listed[0].offset, 2);
        })
        .await;
    })
    .await;
    fixture.shutdown().await;
}

/// The gateway that coordinated a transaction stopped between its end and its
/// last record. The next one adds what is missing, once.
#[tokio::test(flavor = "current_thread")]
async fn a_transaction_half_way_to_its_topics_is_finished() {
    let (fixture, _listener) = fixture(brokers(DeploymentMode::Single).await).await;
    let by = LEFT;
    // The producer sent two batches again.
    left_committed(&fixture, (TOPIC, 1), &[0, 1, 2, 1, 2, 3, 4]).await;
    let there = [0, 1].map(|sequence| {
        let id = stored_record::message_id(numbered(by, sequence), 0);
        (id, valued(sequence))
    });
    left(&fixture, TOPIC, 1, there.into()).await;
    with_transactions(&fixture, async |address| {
        let read = fixture.read(5).await;
        let values = read.iter().map(|read| read.record.value.clone().unwrap());
        let expected = (0..5).map(|sequence| format!("value-{sequence}").into_bytes());
        assert_eq!(Vec::from_iter(values), Vec::from_iter(expected));
        // The producer's next one comes behind, and nothing between.
        let mut client = Client::connect(address).await;
        assert_eq!(client.end(ID, by, true).await, error::NONE);
        let mut producer = Transactional {
            client,
            by,
            next: [0, 5],
        };
        assert_eq!(producer.add().await, [error::NONE; 2]);
        assert_eq!(producer.send(1, &sample("next")).await.0, error::NONE);
        assert_eq!(producer.end(true).await, error::NONE);
        let read = fixture.read(8).await;
        assert_eq!(records_of(&read[5..]), stored(1, &sample("next")));
    })
    .await;
    fixture.shutdown().await;
}

fn records_of(reads: &[super::produce::Read]) -> Vec<Sent> {
    records(reads, 1)
}

/// One gateway beside each broker, given to `test` by their addresses.
async fn with_three(fixture: &Fixture, test: impl AsyncFnOnce(&[SocketAddr])) {
    let (mut links, mut addresses, mut gateways) = (Vec::new(), Vec::new(), Vec::new());
    for index in 0..3 {
        let (own, cluster, listener) = gateway(&fixture.brokers, index).await;
        let node = fixture.brokers.node(index);
        let groups = Groups::new(own.clone(), node, group_limits(), keeping());
        let transactions = Transactions::new(own.clone(), node, rules(producing()));
        links.push(own);
        addresses.push(listener.local_addr().unwrap());
        gateways.push((cluster, listener, groups, transactions));
    }
    let serving = (gateways.into_iter()).map(async |(cluster, listener, groups, transactions)| {
        let workers = vec![(listener, &cluster)];
        let kept = (&groups, Some(&transactions));
        match serve_grouped(fixture, workers, kept, OPEN, Limits::default()).await {}
    });
    let bounded = tokio::time::timeout(Duration::from_secs(60), test(&addresses));
    tokio::select! {
        _ = futures::future::join_all(serving) => unreachable!(),
        finished = bounded => finished.expect("the gateways made no bounded progress"),
    }
    for links in links {
        links.shutdown().await.unwrap();
    }
}

/// A program that finds its coordinators as Kafka clients do.
struct Program<'a> {
    addresses: &'a [SocketAddr],
    by: By,
    next: i32,
}

impl Program<'_> {
    /// The gateway that coordinates `key`, a group or a transactional ID by
    /// `kind`.
    async fn find(&self, key: &str, kind: i8) -> usize {
        let mut client = Client::connect(self.addresses[0]).await;
        loop {
            let mut body = Vec::new();
            let mut writer = Writer::new(&mut body);
            writer.string(key, false);
            writer.i8(kind);
            let answer = client.call(Api::FindCoordinator, 1, &body).await;
            let mut reader = Reader::new(&answer);
            reader.i32().unwrap();
            let code = reader.i16().unwrap();
            reader.nullable_string(false).unwrap();
            if code == error::NONE {
                return usize::try_from(reader.i32().unwrap()).unwrap();
            }
            assert_eq!(code, error::COORDINATOR_NOT_AVAILABLE);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Have the coordinator of `key` answer `ask` with codes, and any later
    /// one that has the lead then, until none of them says to ask again.
    async fn ask(&self, (key, kind): (&str, i8), ask: impl AsyncFn(&mut Client) -> Vec<i16>) {
        loop {
            let index = self.find(key, kind).await;
            let mut client = Client::connect(self.addresses[index]).await;
            let codes = ask(&mut client).await;
            if codes.iter().all(|code| *code == error::NONE) {
                return;
            }
            let moved = [error::NOT_COORDINATOR, error::COORDINATOR_NOT_AVAILABLE];
            assert!(codes.iter().all(|code| moved.contains(code)), "{codes:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// A connection to the gateway beside the leader of partition 0.
    async fn leader(&self) -> Client {
        let mut client = Client::connect(self.addresses[0]).await;
        loop {
            let known = client.metadata(9, Some(&[TOPIC])).await;
            let partitions = &known.topics[0].partitions;
            let leader = partitions.iter().find(|given| given.index == 0);
            let leader = leader.and_then(|given| usize::try_from(given.leader).ok());
            if let Some(leader) = leader {
                return Client::connect(self.addresses[leader]).await;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The offset after the last record of partition 0.
    async fn latest(&self) -> i64 {
        loop {
            let asked = [(TOPIC, vec![(0, sentinel::LATEST_TIMESTAMP)])];
            let listed = self.leader().await.list(6, &asked).await;
            if listed[0].error == error::NONE {
                return listed[0].offset;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Send `records` for partition 0 until they are taken.
    async fn send(&mut self, records: &[Sent]) {
        let producer = Producer {
            id: self.by.producer,
            epoch: self.by.epoch,
            sequence: self.next,
        };
        let batch = encode(Some(producer), 0x10, 1, records);
        self.next = after(self.next, records.len());
        loop {
            let mut client = self.leader().await;
            let topics: [Asked<'_>; 1] = [(TOPIC, vec![(0, Some(&batch[..]))])];
            let settings = (Some(ID), sentinel::ACKS_ALL, 2000);
            let answer = client.produce_with(9, settings, &topics).await;
            match answer[0].1[0].error {
                error::NONE => return,
                code => assert_ne!(code, error::INVALID_TXN_STATE),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// [`brokers`], three of them, whose test topic has deduplication. When a
/// coordinator loses its partition during a commit, it and the next one may both
/// write the records, with the same IDs.
async fn deduplicating() -> ozzy_sim::broker::Cluster {
    ozzy_sim::broker::Cluster::configured(DeploymentMode::Three, None, |config| {
        declare(config, &[(GROUPS, 2), (TRANSACTIONS, 2)]);
        let orders = config.topics.get_mut(TOPIC).unwrap();
        orders.deduplication = Some(ozzy_config::TopicDeduplication {
            window_millis: 60_000,
            max_entries: 4096,
            max_bytes: 16 * 1024 * 1024,
        });
    })
    .await
}

/// Each round of a program reads up to an offset, writes what it made of that,
/// and commits both. The broker beside its coordinator is cut off at another
/// step each time. Every round counts once.
#[tokio::test(flavor = "current_thread")]
async fn each_transaction_counts_once_while_its_coordinator_changes() {
    let (fixture, _listener) = fixture(deduplicating().await).await;
    with_three(&fixture, async |addresses| {
        let by = Cell::new(None);
        let mut program = Program {
            addresses,
            by: By {
                producer: 0,
                epoch: 0,
            },
            next: 0,
        };
        let id = (ID, membership::TRANSACTION_KEY);
        let begun = program.ask(id, async |client| match client.start(ID, None).await {
            Ok(given) => {
                by.set(Some(given));
                vec![error::NONE]
            }
            Err(code) => vec![code],
        });
        begun.await;
        program.by = by.get().unwrap();
        let mut expected = Vec::new();
        for round in 0..5 {
            let coordinator = program.find(ID, membership::TRANSACTION_KEY).await;
            let cut = async |step| {
                if step == round {
                    fixture.brokers.isolate(coordinator, true);
                }
            };
            let by = (ID, program.by);
            let topics = [(TOPIC, vec![0])];
            cut(0).await;
            let add = async |client: &mut Client| client.add_partitions(by, &topics).await;
            program.ask(id, add).await;
            cut(1).await;
            for part in 0..2 {
                let records = sample(&format!("{round}-{part}"));
                program.send(&records).await;
                expected.extend(stored(1, &records));
            }
            cut(2).await;
            let add = async |client: &mut Client| vec![client.add_offsets(by, GROUP).await];
            program.ask(id, add).await;
            let offset = i64::from(round) + 1;
            let given = commit_by(program.by, offset);
            let commit = async |client: &mut Client| client.commit_with(ID, &given).await;
            program.ask((GROUP, membership::GROUP_KEY), commit).await;
            cut(3).await;
            let end = async |client: &mut Client| vec![client.end(ID, by.1, true).await];
            program.ask(id, end).await;
            fixture.brokers.isolate(coordinator, false);
            let read = fixture.read(expected.len()).await;
            assert_eq!(records(&read, 0), expected, "round {round}");
            let known = Cell::new((0, 0));
            let stable = async |client: &mut Client| {
                known.set(client.stable().await);
                match known.get().0 {
                    error::UNSTABLE_OFFSET_COMMIT | error::COORDINATOR_LOAD_IN_PROGRESS => {
                        vec![error::COORDINATOR_NOT_AVAILABLE]
                    }
                    code => vec![code],
                }
            };
            program.ask((GROUP, membership::GROUP_KEY), stable).await;
            assert_eq!(known.get(), (error::NONE, offset), "round {round}");
        }
        let latest = usize::try_from(program.latest().await);
        assert_eq!(latest, Ok(expected.len()), "none twice");
    })
    .await;
    fixture.shutdown().await;
}
