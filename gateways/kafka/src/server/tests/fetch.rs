//! Fetch and `ListOffsets` through the listener, after Kafka producers and
//! a native Ozzy writer.

use super::produce::{sample, stored};
use super::*;
use crate::batch::tests::{Sent, encode, int, long, record_of};
use crate::batch::{Builder, OVERHEAD};
use crate::fetch::tests::{Fetching, Timed, answer, body, list_answer, list_body};
use crate::fetch::{Fetched, Listed};
use ozzy::{RecordInput, SharedTopicWriter};

impl Client {
    /// Fetch `topics` with `(max_wait_ms, min_bytes, max_bytes)`.
    async fn fetch(
        &mut self,
        version: i16,
        settings: (i32, i32, i32),
        topics: &[Fetching<'_>],
    ) -> Vec<(String, Vec<Fetched>)> {
        let correlation = 4000 + i32::from(version);
        let asked = request_of(Api::Fetch, version, correlation, |writer| {
            body(writer, version, settings, topics);
        });
        self.send(&asked).await;
        self.fetched(version, correlation).await
    }

    async fn fetched(&mut self, version: i16, correlation: i32) -> Vec<(String, Vec<Fetched>)> {
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, correlation);
        let mut reader = Reader::new(&bytes);
        reader.tags(version >= 12).unwrap();
        answer(&mut reader, version)
    }

    /// Partition `partition` of the test topic from `offset`, waiting at
    /// most `wait` ms, with at most `bytes` from it.
    pub(super) async fn fetch_one(
        &mut self,
        partition: i32,
        offset: i64,
        (wait, bytes): (i32, i32),
    ) -> Fetched {
        let topics = [(TOPIC, vec![(partition, offset, bytes)])];
        let fetched = self.fetch(12, (wait, 1, 1 << 20), &topics).await;
        let [(name, partitions)] = &fetched[..] else {
            panic!("one topic expected: {fetched:?}");
        };
        assert_eq!(name, TOPIC);
        let [only] = &partitions[..] else {
            panic!("one partition expected: {partitions:?}");
        };
        assert_eq!(only.index, partition);
        only.clone()
    }

    /// Fetch from each `(partition, offset)` until every partition
    /// reaches its `end`, each Fetch from where the last stopped, as a
    /// consumer does.
    async fn fetch_until(
        &mut self,
        version: i16,
        from: &[(i32, i64)],
        end: &[i64],
    ) -> Vec<Vec<(i64, Sent)>> {
        let mut next: Vec<i64> = from.iter().map(|(_, offset)| *offset).collect();
        let mut read = vec![Vec::new(); from.len()];
        while next.iter().zip(end).any(|(next, end)| next < end) {
            let asked = from.iter().zip(&next);
            let partitions = asked.map(|((partition, _), next)| (*partition, *next, 1 << 20));
            let topics = [(TOPIC, partitions.collect())];
            let fetched = self.fetch(version, (500, 1, 1 << 20), &topics).await;
            for (index, partition) in fetched[0].1.iter().enumerate() {
                assert_eq!(partition.error, error::NONE, "version {version}");
                assert_eq!(partition.high_watermark, end[index], "version {version}");
                let got = records(&partition.records);
                if let Some((last, _)) = got.last() {
                    next[index] = last + 1;
                }
                read[index].extend(got);
            }
        }
        read
    }

    pub(super) async fn list(
        &mut self,
        version: i16,
        topics: &[(&str, Vec<Timed>)],
    ) -> Vec<Listed> {
        let correlation = 5000 + i32::from(version);
        let asked = request_of(Api::ListOffsets, version, correlation, |writer| {
            list_body(writer, version, topics);
        });
        self.send(&asked).await;
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, correlation);
        let mut reader = Reader::new(&bytes);
        reader.tags(version >= 6).unwrap();
        let listed = list_answer(&mut reader, version);
        listed
            .into_iter()
            .flat_map(|(_, partitions)| partitions)
            .collect()
    }
}

/// The records of a Fetch answer's batches, with their offsets and whole
/// timestamps.
fn records(bytes: &[u8]) -> Vec<(i64, Sent)> {
    let mut found = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let base = i64::from_be_bytes(rest[..8].try_into().unwrap());
        let length = i32::from_be_bytes(rest[8..12].try_into().unwrap());
        let (batch, after) = rest.split_at(12 + usize::try_from(length).unwrap());
        let read = crate::batch::Batch::read(&mut Reader::new(batch)).unwrap();
        let mut decoded = Vec::new();
        let owned = |bytes: &[u8]| bytes.to_vec();
        for (index, record) in read
            .read_all(&mut decoded, 1 << 20)
            .unwrap()
            .iter()
            .enumerate()
        {
            let sent = Sent {
                timestamp_delta: record.timestamp,
                key: record.key.map(owned),
                value: record.value.map(owned),
                headers: (record.headers.iter())
                    .map(|(name, value)| (owned(name), value.map(owned)))
                    .collect(),
            };
            found.push((base + long(index), sent));
        }
        rest = after;
    }
    found
}

/// `records` stored from `first` on.
fn at(first: i64, records: Vec<Sent>) -> Vec<(i64, Sent)> {
    (first..).zip(records).collect()
}

const TIME: i64 = 1_700_000_000_000;

#[tokio::test(flavor = "current_thread")]
async fn fetched_records_are_the_records_produced_in_every_version() {
    for mode in [DeploymentMode::Single, DeploymentMode::Three] {
        serving(mode, Limits::default(), async |fixture| {
            let mut client = Client::connect(fixture.address).await;
            // The gateway serves every partition, whoever leads it; it
            // takes records only for the partitions its broker leads.
            let leaders = fixture.leaders().await;
            let mut sent = Vec::new();
            for (partition, leader) in leaders.iter().take(2).enumerate() {
                let records = sample(&format!("p{partition}"));
                let batch = encode(None, 0, TIME, &records);
                if *leader == 0 {
                    let appended = client.append(9, int(partition), &batch).await;
                    assert_eq!(appended, (error::NONE, 0));
                } else {
                    fixture
                        .append_native(partition, &stored(TIME, &records))
                        .await;
                }
                sent.push(stored(TIME, &records));
            }
            for version in 4..=12 {
                let read = client
                    .fetch_until(version, &[(0, 0), (1, 1)], &[3, 3])
                    .await;
                let expected = [at(0, sent[0].clone()), at(1, sent[1][1..].to_vec())];
                assert_eq!(read, expected, "version {version}");
            }
        })
        .await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_native_record_is_served_as_its_joined_parts() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut writer = SharedTopicWriter::open(
            &fixture.links,
            TOPIC,
            SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS),
            RetryPolicy::default(),
        )
        .await
        .unwrap();
        let parts = [
            bytes::Bytes::from_static(b"na"),
            bytes::Bytes::from_static(b"tive"),
        ];
        let record = RecordInput::multipart(ozzy::MessageId::new(), parts);
        let pending = writer.send_to_partition(record, 2).await.unwrap();
        pending.confirmed().await.unwrap();
        let mut client = Client::connect(fixture.address).await;
        let fetched = client.fetch_one(2, 0, (500, 1 << 20)).await;
        let native = Sent {
            timestamp_delta: -1,
            ..Sent::value("native")
        };
        assert_eq!(records(&fetched.records), [(0, native)]);
        assert_eq!(fetched.high_watermark, 1);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_fetch_at_the_end_waits_for_the_next_record() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut producer = Client::connect(fixture.address).await;
        let mut consumer = Client::connect(fixture.address).await;
        let first = encode(None, 0, TIME, &[Sent::value("first")]);
        assert_eq!(producer.append(9, 0, &first).await, (error::NONE, 0));
        // Nothing new within the wait: an empty answer at its end.
        let started = Instant::now();
        let quiet = consumer.fetch_one(0, 1, (50, 1 << 20)).await;
        assert!(started.elapsed() >= Duration::from_millis(45));
        assert_eq!((quiet.error, quiet.high_watermark), (error::NONE, 1));
        assert_eq!(quiet.records, [0_u8; 0]);
        // A record that comes while a Fetch waits ends the wait, and a
        // request behind that Fetch is answered after it.
        let topics = [(TOPIC, vec![(0, 1, 1 << 20)])];
        let asked = request_of(Api::Fetch, 12, 77, |writer| {
            body(writer, 12, (20_000, 1, 1 << 20), &topics);
        });
        let mut both = asked;
        both.extend_from_slice(&versions_request(3, 78));
        let started = Instant::now();
        consumer.send(&both).await;
        let second = encode(None, 0, TIME + 1, &[Sent::value("second")]);
        assert_eq!(producer.append(9, 0, &second).await, (error::NONE, 1));
        let fetched = consumer.fetched(12, 77).await;
        assert!(started.elapsed() < Duration::from_secs(10));
        let woke = &fetched[0].1[0];
        let expected = Sent {
            timestamp_delta: TIME + 1,
            ..Sent::value("second")
        };
        assert_eq!(records(&woke.records), [(1, expected)]);
        assert_eq!(consumer.answer().await.0, 78);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn fetches_go_on_where_the_last_stopped_within_their_byte_bounds() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let mut sent = Vec::new();
        for (partition, tag) in [(0, "a"), (0, "b"), (1, "c")] {
            let records = sample(tag);
            let batch = encode(None, 0, TIME, &records);
            client.append(9, partition, &batch).await;
            if partition == 0 {
                sent.extend(stored(TIME, &records));
            }
        }
        let sent = at(0, sent);
        // One byte per partition still takes the first record.
        let mut read = Vec::new();
        for offset in 0..2 {
            let fetched = client.fetch_one(0, offset, (500, 1)).await;
            read.extend(records(&fetched.records));
        }
        let rest = client.fetch_until(12, &[(0, 2)], &[6]).await;
        read.extend(rest.concat());
        assert_eq!(read, sent);
        // One byte per answer: one record, the first that is ready.
        let both = [(TOPIC, vec![(0, 0, 1 << 20), (1, 0, 1 << 20)])];
        let fetched = client.fetch(12, (500, 1, 1), &both).await;
        let [first, second] = &fetched[0].1[..] else {
            panic!("two partitions expected: {fetched:?}");
        };
        let taken = records(&first.records).len() + records(&second.records).len();
        assert_eq!(taken, 1);
        assert_eq!((first.high_watermark, second.high_watermark), (6, 3));
        // Back to an earlier offset, then ahead past one.
        let again = client.fetch_until(12, &[(0, 0)], &[6]).await;
        assert_eq!(again.concat(), sent);
        let ahead = client.fetch_until(12, &[(0, 4)], &[6]).await;
        assert_eq!(ahead.concat(), sent[4..]);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_fetch_waits_for_its_least_bytes_up_to_its_most() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let mut sent = Vec::new();
        // Records of one size, so each bound below holds for any of them.
        for batch in 0..2 {
            let value = |n| Sent::value(&format!("v-{batch}{n}"));
            let records: Vec<_> = (0..3).map(value).collect();
            client.append(9, 0, &encode(None, 0, TIME, &records)).await;
            sent.extend(stored(TIME, &records));
        }
        let sent = at(0, sent);
        let bound = |offset: usize| {
            let record: &Sent = &sent[offset].1;
            Builder::bound(&record_of(record, record.timestamp_delta))
        };
        // An answer with room for two records holds two; it does not wait
        // for more bytes once the third does not fit.
        let most = OVERHEAD + bound(0) + bound(1);
        let topics = [(TOPIC, vec![(0, 0, 1 << 20)])];
        let fetched = client.fetch(12, (2000, 1 << 20, int(most)), &topics).await;
        assert_eq!(records(&fetched[0].1[0].records), sent[..2]);
        // A partition with room for two records takes two, and the next
        // Fetch starts with the record that did not fit.
        let mut batch = Builder::default();
        let mut push = |(offset, record): &(i64, Sent)| {
            batch.push(*offset, &record_of(record, record.timestamp_delta));
            batch.len()
        };
        let most = push(&sent[2]) + bound(3);
        assert!(push(&sent[3]) + bound(4) > most, "record 4 must not fit");
        let topics = [(TOPIC, vec![(0, 2, int(most))])];
        let fetched = client.fetch(12, (300, 1 << 20, 1 << 20), &topics).await;
        assert_eq!(records(&fetched[0].1[0].records), sent[2..4]);
        let rest = client.fetch_until(12, &[(0, 4)], &[6]).await;
        assert_eq!(rest.concat(), sent[4..]);
    })
    .await;
}

/// A consumer that closes sends a Fetch that names nothing, and waits for the
/// answer.
#[tokio::test(flavor = "current_thread")]
async fn a_fetch_that_names_no_partition_is_answered_at_once() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        // Longer than a test may take, as the gateway would wait 30 s.
        let fetched = client.fetch(12, (i32::MAX, 1, 1 << 20), &[]);
        let fetched = tokio::time::timeout(Duration::from_secs(10), fetched).await;
        assert_eq!(fetched.expect("the gateway waits for nothing"), []);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_fetch_out_of_range_or_of_no_partition_says_so() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let batch = encode(None, 0, TIME, &sample("a"));
        client.append(9, 0, &batch).await;
        for offset in [4, 100, -1] {
            let fetched = client.fetch_one(0, offset, (500, 1 << 20)).await;
            assert_eq!(fetched.error, error::OFFSET_OUT_OF_RANGE, "offset {offset}");
            assert_eq!(fetched.records, [0_u8; 0]);
        }
        let topics = [
            (TOPIC, vec![(99, 0, 1 << 20), (0, 0, 1 << 20)]),
            ("absent", vec![(0, 0, 1 << 20)]),
        ];
        let fetched = client.fetch(12, (20_000, 1, 1 << 20), &topics).await;
        let errors: Vec<_> = (fetched.iter())
            .flat_map(|(_, partitions)| partitions.iter().map(|p| (p.index, p.error)))
            .collect();
        let unknown = error::UNKNOWN_TOPIC_OR_PARTITION;
        assert_eq!(errors, [(99, unknown), (0, error::NONE), (0, unknown)]);
        // An error ends the wait at once; the good partition's end is known.
        assert_eq!(fetched[0].1[1].high_watermark, 3);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn list_offsets_finds_the_first_offset_the_end_and_a_time() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let batch = encode(None, 0, TIME, &sample("a"));
        client.append(9, 0, &batch).await;
        let later = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
            + 3_600_000;
        for version in 1..=6 {
            let asked = [
                (
                    TOPIC,
                    vec![
                        (0, sentinel::EARLIEST_TIMESTAMP),
                        (0, sentinel::LATEST_TIMESTAMP),
                        (0, 0),
                        (0, later),
                        (1, sentinel::LATEST_TIMESTAMP),
                        (9, sentinel::LATEST_TIMESTAMP),
                    ],
                ),
                ("absent", vec![(0, sentinel::LATEST_TIMESTAMP)]),
            ];
            let listed = client.list(version, &asked).await;
            let found: Vec<_> = (listed.iter())
                .map(|listed| (listed.index, listed.error, listed.timestamp, listed.offset))
                .collect();
            let unknown = error::UNKNOWN_TOPIC_OR_PARTITION;
            let expected = [
                (0, error::NONE, sentinel::NO_TIMESTAMP, 0),
                (0, error::NONE, sentinel::NO_TIMESTAMP, 3),
                (0, error::NONE, 0, 0),
                (0, error::NONE, sentinel::NO_TIMESTAMP, sentinel::NO_OFFSET),
                (1, error::NONE, sentinel::NO_TIMESTAMP, 0),
                (9, unknown, sentinel::NO_TIMESTAMP, sentinel::NO_OFFSET),
                (0, unknown, sentinel::NO_TIMESTAMP, sentinel::NO_OFFSET),
            ];
            assert_eq!(found, expected, "version {version}");
        }
    })
    .await;
}

impl Fixture {
    /// Append `records` to `partition` with a native writer, as the
    /// gateway would store them.
    async fn append_native(&self, partition: usize, records: &[Sent]) {
        let mut writer = SharedTopicWriter::open(
            &self.links,
            TOPIC,
            SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS),
            RetryPolicy::default(),
        )
        .await
        .unwrap();
        for sent in records {
            let record = crate::batch::Record {
                timestamp: sent.timestamp_delta,
                key: sent.key.as_deref(),
                value: sent.value.as_deref(),
                headers: (sent.headers.iter())
                    .map(|(name, value)| (&name[..], value.as_deref()))
                    .collect(),
            };
            let input =
                RecordInput::multipart(ozzy::MessageId::new(), crate::record::owned_parts(&record));
            let number = u32::try_from(partition).unwrap();
            let pending = writer.send_to_partition(input, number).await.unwrap();
            pending.confirmed().await.unwrap();
        }
    }
}
