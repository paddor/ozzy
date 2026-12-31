//! Produce and `InitProducerId` through the listener, read back with a
//! native Ozzy reader.

use super::*;
use crate::batch::tests::{Sent, encode, int, long};
use crate::batch::{Producer, crc32c};
use crate::produce::Appended;
use crate::produce::tests::{Asked, answer, body};
use crate::record;
use crate::transactions::request::tests::{init_answer, init_body};
use ozzy::{MessageId, TopicReader, TopicReaderConfig};

/// What a native reader got: partition, offset, message ID, and the Kafka
/// record the gateway stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Read {
    pub(super) partition: u32,
    pub(super) offset: u64,
    pub(super) id: MessageId,
    pub(super) record: Sent,
}

impl Client {
    async fn produce_request(
        &mut self,
        version: i16,
        settings: (Option<&str>, i16, i32),
        topics: &[Asked<'_>],
    ) -> i32 {
        let correlation = 2000 + i32::from(version);
        let asked = request_of(Api::Produce, version, correlation, |writer| {
            body(writer, version, settings, topics);
        });
        self.send(&asked).await;
        correlation
    }

    /// Produce and wait for the brokers (`acks=-1`).
    pub(super) async fn produce(
        &mut self,
        version: i16,
        topics: &[Asked<'_>],
    ) -> Vec<(String, Vec<Appended>)> {
        self.produce_with(version, (None, sentinel::ACKS_ALL, 15_000), topics)
            .await
    }

    pub(super) async fn produce_with(
        &mut self,
        version: i16,
        settings: (Option<&str>, i16, i32),
        topics: &[Asked<'_>],
    ) -> Vec<(String, Vec<Appended>)> {
        let correlation = self.produce_request(version, settings, topics).await;
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, correlation);
        let mut reader = Reader::new(&bytes);
        reader.tags(version >= 9).unwrap();
        answer(&mut reader, version)
    }

    /// One batch to one partition of the test topic: its error and base
    /// offset.
    pub(super) async fn append(
        &mut self,
        version: i16,
        partition: i32,
        batch: &[u8],
    ) -> (i16, i64) {
        let topics = [(TOPIC, vec![(partition, Some(batch))])];
        let appended = self.produce(version, &topics).await;
        assert_eq!((appended.len(), &*appended[0].0), (1, TOPIC));
        let [only] = appended[0].1[..] else {
            panic!("one partition expected: {appended:?}");
        };
        assert_eq!(only.index, partition);
        (only.error, only.base_offset)
    }

    /// The error, producer ID, and epoch of an `InitProducerId` answer.
    pub(super) async fn init(
        &mut self,
        version: i16,
        transaction: Option<&str>,
    ) -> (i16, i64, i16) {
        let correlation = 3000 + i32::from(version);
        let asked = request_of(Api::InitProducerId, version, correlation, |writer| {
            init_body(writer, version, transaction, None);
        });
        self.send(&asked).await;
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, correlation);
        let mut reader = Reader::new(&bytes);
        reader.tags(version >= 2).unwrap();
        init_answer(&mut reader, version)
    }
}

impl Fixture {
    /// The first `count` records of the test topic, by partition and
    /// offset, as a native reader sees them.
    pub(super) async fn read(&self, count: usize) -> Vec<Read> {
        let config = TopicReaderConfig::default();
        let mut reader = TopicReader::open(self.links.clone(), TOPIC, config)
            .await
            .unwrap();
        let mut read = Vec::with_capacity(count);
        for _ in 0..count {
            let got = reader.next().await.unwrap();
            let parts: Vec<&[u8]> = got
                .payload
                .as_slice()
                .iter()
                .map(|part| &part[..])
                .collect();
            let stored = record::stored(&parts).expect("a record the gateway wrote");
            let owned = |bytes: &[u8]| bytes.to_vec();
            read.push(Read {
                partition: got.partition,
                offset: got.offset.get(),
                id: got.message_id,
                record: Sent {
                    timestamp_delta: stored.timestamp,
                    key: stored.key.map(owned),
                    value: stored.value.map(owned),
                    headers: (stored.headers.iter())
                        .map(|(name, value)| (owned(name), value.map(owned)))
                        .collect(),
                },
            });
        }
        reader.close().await.unwrap();
        read.sort_by_key(|read| (read.partition, read.offset));
        read
    }
}

/// Three records that use what a Kafka record can hold.
pub(super) fn sample(tag: &str) -> Vec<Sent> {
    vec![
        Sent {
            timestamp_delta: 0,
            key: Some(b"key".to_vec()),
            value: Some(format!("{tag}-0").into_bytes()),
            headers: vec![
                (b"trace".to_vec(), Some(b"1".to_vec())),
                (b"trace".to_vec(), None),
            ],
        },
        Sent {
            timestamp_delta: 7,
            key: None,
            value: None,
            headers: Vec::new(),
        },
        Sent {
            timestamp_delta: 9,
            key: Some(Vec::new()),
            value: Some(format!("{tag}-2").into_bytes()),
            headers: Vec::new(),
        },
    ]
}

/// `records` as a reader gets them back: with whole timestamps.
pub(super) fn stored(base_timestamp: i64, records: &[Sent]) -> Vec<Sent> {
    let whole = |sent: &Sent| Sent {
        timestamp_delta: base_timestamp + sent.timestamp_delta,
        ..sent.clone()
    };
    records.iter().map(whole).collect()
}

#[tokio::test(flavor = "current_thread")]
async fn produced_records_are_confirmed_in_order_and_read_back_as_sent() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let mut expected = Vec::new();
        let mut ends = [0_u64; PARTITIONS as usize];
        // Every version, twice around the partitions.
        for (round, version) in (3..=9).chain(3..=9).enumerate() {
            let partition = round % ends.len();
            let records = sample(&format!("v{version}-{round}"));
            let base_timestamp = 1_700_000_000_000 + long(round);
            let batch = encode(None, 0, base_timestamp, &records);
            let appended = client.append(version, int(partition), &batch).await;
            let base = ends[partition].cast_signed();
            assert_eq!(appended, (error::NONE, base), "version {version}");
            for record in stored(base_timestamp, &records) {
                expected.push((int(partition).cast_unsigned(), ends[partition], record));
                ends[partition] += 1;
            }
        }
        expected.sort_by_key(|(partition, offset, _)| (*partition, *offset));
        let read = fixture.read(expected.len()).await;
        let found: Vec<_> = (read.iter())
            .map(|read| (read.partition, read.offset, read.record.clone()))
            .collect();
        assert_eq!(found, expected);
        // A producer without an ID gets a fresh message ID per record.
        let mut ids: Vec<_> = read.iter().map(|read| read.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), expected.len());
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn one_request_appends_to_many_partitions_and_two_connections_share_a_topic() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut first = Client::connect(fixture.address).await;
        let mut second = Client::connect(fixture.address).await;
        let batches: Vec<Vec<u8>> = (0..PARTITIONS)
            .map(|partition| encode(None, 0, 50, &sample(&format!("p{partition}"))))
            .collect();
        let partitions = |from: i32| -> Vec<(i32, Option<&[u8]>)> {
            (from..PARTITIONS)
                .map(|partition| (partition, Some(&batches[partition as usize][..])))
                .collect()
        };
        // Both requests are on their way before either is answered.
        let (whole, half) = ([(TOPIC, partitions(0))], [(TOPIC, partitions(2))]);
        let one = first
            .produce_request(9, (None, sentinel::ACKS_ALL, 15_000), &whole)
            .await;
        let two = second.produce_request(3, (None, 1, 15_000), &half).await;
        let (echoed, bytes) = first.answer().await;
        assert_eq!(echoed, one);
        let mut reader = Reader::new(&bytes);
        reader.tags(true).unwrap();
        let appended = answer(&mut reader, 9);
        let (echoed, bytes) = second.answer().await;
        assert_eq!(echoed, two);
        let shared = answer(&mut Reader::new(&bytes), 3);
        // Each batch got three offsets of its own, whoever came first.
        let mut bases: Vec<(i32, i64)> = (appended.iter().chain(&shared))
            .flat_map(|(_, partitions)| partitions)
            .map(|partition| {
                assert_eq!(partition.error, error::NONE);
                (partition.index, partition.base_offset)
            })
            .collect();
        bases.sort_unstable();
        assert_eq!(bases, [(0, 0), (1, 0), (2, 0), (2, 3), (3, 0), (3, 3)]);
        let read = fixture.read(18).await;
        for batch in read.chunks(3) {
            // A batch's records lie together and in order.
            let tags: Vec<_> = (batch.iter())
                .map(|read| read.record.value.clone().unwrap_or_default())
                .collect();
            let tag = format!("p{}", batch[0].partition);
            assert_eq!(tags[0], format!("{tag}-0").into_bytes());
            assert_eq!(tags[2], format!("{tag}-2").into_bytes());
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_idempotent_producer_gets_an_id_and_its_retry_repeats_its_message_ids() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let mut ids = Vec::new();
        for version in 0..=5 {
            let (code, id, epoch) = client.init(version, None).await;
            assert_eq!((code, epoch), (error::NONE, 0), "version {version}");
            assert!(id > 0, "a positive ID: {id}");
            ids.push(id);
            // A transaction is refused: the gateway has none.
            let refused = client.init(version, Some("tx")).await;
            let code = error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
            assert_eq!(
                refused,
                (code, sentinel::NO_PRODUCER_ID, sentinel::NO_PRODUCER_EPOCH)
            );
        }
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 6, "every producer gets its own ID");

        let producer = Producer {
            id: ids[0],
            epoch: 0,
            sequence: 40,
        };
        let batch = encode(Some(producer), 0, 99, &sample("idem"));
        // The batch and its retry. The test topic keeps both.
        assert_eq!(client.append(9, 1, &batch).await, (error::NONE, 0));
        assert_eq!(client.append(9, 1, &batch).await, (error::NONE, 3));
        let read = fixture.read(6).await;
        let found: Vec<_> = read.iter().map(|read| read.id).collect();
        let derived: Vec<_> = (0..3)
            .map(|index| record::message_id(producer, index))
            .collect();
        assert_eq!(found, [&derived[..], &derived[..]].concat());
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_idempotent_retry_on_a_deduplicating_topic_is_stored_once() {
    let brokers = ozzy_sim::broker::Cluster::configured(DeploymentMode::Single, None, |config| {
        let topic = config.topics.get_mut(TOPIC).unwrap();
        topic.deduplication = Some(ozzy_config::TopicDeduplication {
            window_millis: 60_000,
            max_entries: 1024,
            max_bytes: 4 * 1024 * 1024,
        });
    })
    .await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let (_, id, epoch) = client.init(4, None).await;
        let producer = Producer {
            id,
            epoch,
            sequence: 0,
        };
        let batch = encode(Some(producer), 0, 99, &sample("once"));
        let first = client.append(9, 1, &batch).await;
        assert_eq!(first, (error::NONE, 0));
        // The retry of a batch whose answer was lost, and a new batch.
        let retried = client.append(9, 1, &batch).await;
        let next = Producer {
            sequence: 3,
            ..producer
        };
        let later = encode(Some(next), 0, 100, &sample("next"));
        let appended = client.append(9, 1, &later).await;
        let read = fixture.read(6).await;
        let found: Vec<_> = read.iter().map(|read| read.id).collect();
        let derived: Vec<_> = (0..6)
            .map(|index| record::message_id(producer, index))
            .collect();
        assert_eq!(found, derived, "the retry stored nothing");
        assert_eq!(
            retried,
            (error::NONE, 0),
            "a retry is confirmed: {retried:?}"
        );
        assert_eq!(appended, (error::NONE, 3));
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_batch_fails_its_partition_and_appends_nothing() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let good = encode(None, 0, 1, &sample("good"));
        // One bit of a value: only the checksum can tell.
        let mut corrupt = good.clone();
        let value = corrupt.windows(6).position(|bytes| bytes == b"good-0");
        corrupt[value.unwrap()] ^= 1;
        // A codec Kafka does not define.
        let compressed = encode(None, 5, 1, &sample("undefined"));
        let transactional = encode(None, 0x10, 1, &sample("tx"));
        let two = [good.clone(), good.clone()].concat();
        let none = encode(None, 0, 1, &[]);
        // One record more than a kilobyte: the test topic's writer takes
        // records up to that. Nothing of its batch is appended.
        let mut large = sample("large");
        large[2].value = Some(vec![b'x'; 2000]);
        let large = encode(None, 0, 1, &large);
        for version in [3, 9] {
            let topics = [
                (
                    TOPIC,
                    vec![
                        (0, Some(&corrupt[..])),
                        (1, Some(&good[..])),
                        (2, Some(&compressed[..])),
                        (3, Some(&transactional[..])),
                        (4, Some(&good[..])),
                        (-1, Some(&good[..])),
                        (0, Some(&two[..])),
                        (0, None),
                        (0, Some(&none[..])),
                        (0, Some(&large[..])),
                    ],
                ),
                ("missing", vec![(0, Some(&good[..]))]),
                ("", vec![(0, Some(&good[..]))]),
            ];
            let appended = client.produce(version, &topics).await;
            let codes = |topic: usize| -> Vec<_> {
                let partitions = appended[topic].1.iter();
                partitions
                    .map(|p| (p.index, p.error, p.base_offset))
                    .collect()
            };
            let base = if version == 3 { 0 } else { 3 };
            let expected = [
                (0, error::CORRUPT_MESSAGE, sentinel::NO_OFFSET),
                (1, error::NONE, base),
                (2, error::UNSUPPORTED_COMPRESSION_TYPE, sentinel::NO_OFFSET),
                (3, error::INVALID_TXN_STATE, sentinel::NO_OFFSET),
                (4, error::UNKNOWN_TOPIC_OR_PARTITION, sentinel::NO_OFFSET),
                (-1, error::UNKNOWN_TOPIC_OR_PARTITION, sentinel::NO_OFFSET),
                (0, error::INVALID_RECORD, sentinel::NO_OFFSET),
                (0, error::INVALID_RECORD, sentinel::NO_OFFSET),
                (0, error::INVALID_RECORD, sentinel::NO_OFFSET),
                (0, error::MESSAGE_TOO_LARGE, sentinel::NO_OFFSET),
            ];
            assert_eq!(codes(0), expected, "version {version}");
            assert_eq!(
                codes(1),
                [(0, error::UNKNOWN_TOPIC_OR_PARTITION, sentinel::NO_OFFSET)]
            );
            assert_eq!(
                codes(2),
                [(0, error::INVALID_TOPIC_EXCEPTION, sentinel::NO_OFFSET)]
            );
            // A request the gateway refuses whole says so per partition.
            let topics = [(TOPIC, vec![(1, Some(&good[..])), (2, Some(&good[..]))])];
            for (settings, code) in [
                (
                    (Some("tx"), sentinel::ACKS_ALL, 1000),
                    error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
                ),
                ((None, 2, 1000), error::INVALID_REQUIRED_ACKS),
                ((None, -2, 1000), error::INVALID_REQUIRED_ACKS),
            ] {
                let appended = client.produce_with(version, settings, &topics).await;
                let codes: Vec<_> = appended[0]
                    .1
                    .iter()
                    .map(|p| (p.error, p.base_offset))
                    .collect();
                assert_eq!(
                    codes,
                    [(code, sentinel::NO_OFFSET), (code, sentinel::NO_OFFSET)]
                );
            }
        }
        // A marker on every partition, then read: the two good batches
        // and the markers are all there is.
        let marker = encode(None, 0, 1, &[Sent::value("marker")]);
        for partition in 0..PARTITIONS {
            let base = if partition == 1 { 6 } else { 0 };
            assert_eq!(
                client.append(9, partition, &marker).await,
                (error::NONE, base)
            );
        }
        let read = fixture.read(10).await;
        let values: Vec<_> = (read.iter())
            .map(|read| {
                (
                    read.partition,
                    read.record.value.clone().unwrap_or_default(),
                )
            })
            .collect();
        let marker = |partition| (partition, b"marker".to_vec());
        let mut expected = vec![marker(0)];
        for _ in 0..2 {
            expected.push((1, b"good-0".to_vec()));
            expected.push((1, Vec::new()));
            expected.push((1, b"good-2".to_vec()));
        }
        expected.extend([marker(1), marker(2), marker(3)]);
        assert_eq!(values, expected);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn acks_zero_gets_no_answer_and_a_refusal_closes_the_connection() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let batch = encode(None, 0, 5, &sample("quiet"));
        let corrupt = &batch[..batch.len() - 1];
        for version in [3, 9] {
            let mut client = Client::connect(fixture.address).await;
            // An admitted batch is not answered.
            let topics = [(TOPIC, vec![(2, Some(&batch[..]))])];
            client
                .produce_request(version, (None, 0, 1000), &topics)
                .await;
            client.send(&versions_request(3, 70)).await;
            assert_eq!(client.answer().await.0, 70, "the next answer");
            // A refused one closes the connection, as Kafka does.
            let topics = [(TOPIC, vec![(2, Some(corrupt))])];
            client
                .produce_request(version, (None, 0, 1000), &topics)
                .await;
            client.closed().await;
        }
        let read = fixture.read(6).await;
        let stored = stored(5, &sample("quiet"));
        let found: Vec<_> = read.iter().map(|read| read.record.clone()).collect();
        assert_eq!(found, [&stored[..], &stored[..]].concat());
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_malformed_produce_closes_the_connection() {
    let limits = Limits {
        request_partitions: 2,
        ..Limits::default()
    };
    serving(DeploymentMode::Single, limits, async |fixture| {
        let good = encode(None, 0, 1, &sample("good"));
        let partitions = |count: i32| -> Vec<(i32, Option<&[u8]>)> {
            (0..count)
                .map(|partition| (partition, Some(&good[..])))
                .collect()
        };
        for version in [3, 9] {
            // One partition over the limit, across two topics.
            let mut over = Client::connect(fixture.address).await;
            let topics = [(TOPIC, partitions(2)), (TOPIC, partitions(1))];
            over.produce_request(version, (None, sentinel::ACKS_ALL, 1000), &topics)
                .await;
            over.closed().await;
            // A body cut short, with a size that says so.
            let mut cut = Client::connect(fixture.address).await;
            let whole = request_of(Api::Produce, version, 1, |writer| {
                body(
                    writer,
                    version,
                    (None, sentinel::ACKS_ALL, 1000),
                    &[(TOPIC, partitions(1))],
                );
            });
            let mut short = whole[..whole.len() - 20].to_vec();
            let size = (short.len() - 4) as u32;
            short[..4].copy_from_slice(&size.to_be_bytes());
            cut.send(&short).await;
            cut.closed().await;
        }
        // Nothing was appended, and the listener still serves.
        let mut client = Client::connect(fixture.address).await;
        assert_eq!(client.append(9, 0, &good).await, (error::NONE, 0));
        assert_eq!(crc32c(b""), 0);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn only_the_gateway_beside_a_partitions_leader_takes_its_records() {
    serving(DeploymentMode::Three, Limits::default(), async |fixture| {
        let leaders = fixture.leaders().await;
        let mut client = Client::connect(fixture.address).await;
        // What Metadata says is what Produce goes by.
        let told = client.metadata(9, Some(&[TOPIC])).await;
        let told: Vec<_> = told.topics[0].partitions.iter().map(|p| p.leader).collect();
        assert_eq!(told, leaders);
        let batch = encode(None, 0, 5, &sample("led"));
        let mut taken = 0;
        for (partition, leader) in leaders.iter().enumerate() {
            let appended = client.append(9, int(partition), &batch).await;
            if *leader == 0 {
                assert_eq!(appended, (error::NONE, 0), "partition {partition}");
                taken += 3;
            } else {
                let refused = (error::NOT_LEADER_OR_FOLLOWER, sentinel::NO_OFFSET);
                assert_eq!(appended, refused, "partition {partition}");
            }
        }
        let read = fixture.read(taken).await;
        let partitions: Vec<_> = read.iter().map(|read| read.partition as usize).collect();
        assert!(partitions.iter().all(|partition| leaders[*partition] == 0));
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn records_not_confirmed_in_time_time_out_and_still_land() {
    serving(DeploymentMode::Three, Limits::default(), async |fixture| {
        let leaders = fixture.leaders().await;
        let partition = leaders.iter().position(|leader| *leader == 0);
        let partition = int(partition.expect("the first broker leads a partition"));
        let mut client = Client::connect(fixture.address).await;
        let before = encode(None, 0, 5, &sample("before"));
        assert_eq!(client.append(9, partition, &before).await, (error::NONE, 0));
        // Alone, the leader cannot confirm: no follower hears it.
        fixture.brokers.isolate(0, true);
        let late = encode(None, 0, 6, &sample("late"));
        let topics = [(TOPIC, vec![(partition, Some(&late[..]))])];
        let asked = tokio::time::Instant::now();
        let appended = client
            .produce_with(9, (None, sentinel::ACKS_ALL, 300), &topics)
            .await;
        let waited = asked.elapsed();
        let codes: Vec<_> = appended[0]
            .1
            .iter()
            .map(|p| (p.error, p.base_offset))
            .collect();
        assert_eq!(codes, [(error::REQUEST_TIMED_OUT, sentinel::NO_OFFSET)]);
        assert!(
            waited >= Duration::from_millis(300),
            "answered after {waited:?}"
        );
        // The outcome was unknown, not a refusal: the writer kept the
        // records and a leader takes them.
        fixture.brokers.isolate(0, false);
        let read = fixture.read(6).await;
        let found: Vec<_> = read.iter().map(|read| read.record.clone()).collect();
        let expected = [stored(5, &sample("before")), stored(6, &sample("late"))].concat();
        assert_eq!(found, expected);
        assert!(read.iter().all(|read| read.partition == partition as u32));
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn compressed_batches_are_decoded_and_read_back_as_sent() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        // Each codec at the oldest Produce version that may carry it, but
        // LZ4 at the newest.
        let sent = [(1, "gzip"), (2, "snappy"), (3, "lz4"), (4, "zstd")];
        for (partition, (codec, name)) in (0..).zip(sent) {
            let version = [3, 3, 9, 7][usize::try_from(partition).unwrap()];
            let batch = encode(None, codec, 10 * i64::from(codec), &sample(name));
            let appended = client.append(version, partition, &batch).await;
            assert_eq!(appended, (error::NONE, 0), "{name}");
        }
        // The fixture takes 64 records and 32 KiB decoded per batch.
        let many: Vec<Sent> = (0..65).map(|n| Sent::value(&n.to_string())).collect();
        let wide: Vec<Sent> = (0..40)
            .map(|_| Sent {
                value: Some(vec![b'w'; 1000]),
                ..Sent::value("")
            })
            .collect();
        let (many, wide) = (encode(None, 3, 1, &many), encode(None, 4, 1, &wide));
        assert!(wide.len() < 1024, "compressed to {} bytes", wide.len());
        let topics = [(TOPIC, vec![(3, Some(&many[..])), (0, Some(&wide[..]))])];
        let appended = client.produce(9, &topics).await;
        let codes: Vec<_> = (appended[0].1.iter())
            .map(|p| (p.index, p.error, p.base_offset))
            .collect();
        let refused = [
            (3, error::MESSAGE_TOO_LARGE, sentinel::NO_OFFSET),
            (0, error::MESSAGE_TOO_LARGE, sentinel::NO_OFFSET),
        ];
        assert_eq!(codes, refused);
        // Only the four good batches landed.
        let read = fixture.read(12).await;
        let found: Vec<_> = read.iter().map(|read| read.record.clone()).collect();
        let expected: Vec<_> = (sent.iter())
            .flat_map(|&(codec, name)| stored(10 * i64::from(codec), &sample(name)))
            .collect();
        assert_eq!(found, expected);
        let more = encode(None, 0, 30, &sample("after"));
        assert_eq!(client.append(9, 0, &more).await, (error::NONE, 3));
    })
    .await;
}
