//! Several requests on one connection at once.

use super::produce::{sample, stored};
use super::*;
use crate::batch::Producer;
use crate::batch::tests::{Sent, encode, int, long};
use crate::produce::tests::{answer as produced, body as produce_body};

/// A framed version 9 Produce request of one batch to `partition`.
fn produce(correlation: i32, acks: i16, partition: i32, batch: &[u8]) -> Vec<u8> {
    request_of(Api::Produce, 9, correlation, |writer| {
        let topics = [(TOPIC, vec![(partition, Some(batch))])];
        produce_body(writer, 9, (None, acks, 15_000), &topics);
    })
}

/// The error and base offset of each partition of a version 9 Produce
/// answer.
fn appended(bytes: &[u8]) -> Vec<(i16, i64)> {
    let mut reader = Reader::new(bytes);
    reader.tags(true).unwrap();
    let topics = produced(&mut reader, 9);
    let partitions = topics.into_iter().flat_map(|(_, partitions)| partitions);
    partitions.map(|p| (p.error, p.base_offset)).collect()
}

/// What one request of a burst gets back.
enum Expected {
    /// A Produce answer with this base offset.
    Appended(i64),
    /// Some other answer.
    Answer,
    /// None at all: `acks=0`.
    Nothing,
}

#[tokio::test(flavor = "current_thread")]
async fn requests_sent_at_once_are_answered_in_order_and_append_in_order() {
    // All at once, and a few bytes at a time while answers go out, with
    // room for many requests at once and for two.
    for (pipelined, chunk) in [(8, usize::MAX), (2, 7)] {
        let limits = Limits {
            pipelined,
            ..Limits::default()
        };
        serving(DeploymentMode::Single, limits, async |fixture| {
            let (mut burst, mut expected, mut records) = (Vec::new(), Vec::new(), Vec::new());
            let mut ends = [0_u64; 2];
            for round in 0..16_usize {
                let correlation = 100 + int(round);
                let request = match round % 4 {
                    1 => {
                        expected.push((correlation, Expected::Answer));
                        versions_request(3, correlation)
                    }
                    3 => {
                        expected.push((correlation, Expected::Answer));
                        request_of(Api::Metadata, 9, correlation, |writer| {
                            body(writer, 9, Some(&[TOPIC]));
                        })
                    }
                    _ => {
                        let partition = usize::from(round % 8 < 4);
                        let tag = format!("round-{round}");
                        let base_timestamp = long(round);
                        let batch = encode(None, 0, base_timestamp, &sample(&tag));
                        let acks = if round == 6 { 0 } else { sentinel::ACKS_ALL };
                        expected.push((
                            correlation,
                            match acks {
                                0 => Expected::Nothing,
                                _ => Expected::Appended(ends[partition].cast_signed()),
                            },
                        ));
                        for record in stored(base_timestamp, &sample(&tag)) {
                            records.push((int(partition).cast_unsigned(), ends[partition], record));
                            ends[partition] += 1;
                        }
                        produce(correlation, acks, int(partition), &batch)
                    }
                };
                burst.extend_from_slice(&request);
            }
            let mut client = Client::connect(fixture.address).await;
            for piece in burst.chunks(chunk) {
                client.send(piece).await;
                tokio::task::yield_now().await;
            }
            for (correlation, wanted) in expected {
                let answer = match wanted {
                    Expected::Nothing => continue,
                    Expected::Answer => None,
                    Expected::Appended(base) => Some(vec![(error::NONE, base)]),
                };
                let (echoed, bytes) = client.answer().await;
                assert_eq!(echoed, correlation, "pipelined {pipelined}, chunk {chunk}");
                if let Some(answer) = answer {
                    assert_eq!(appended(&bytes), answer, "correlation {correlation}");
                }
            }
            records.sort_by_key(|(partition, offset, _)| (*partition, *offset));
            let read = fixture.read(records.len()).await;
            let found: Vec<(u32, u64, Sent)> = (read.into_iter())
                .map(|read| (read.partition, read.offset, read.record))
                .collect();
            assert_eq!(found, records, "pipelined {pipelined}, chunk {chunk}");
        })
        .await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_request_that_closes_the_connection_is_answered_after_those_before_it() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let batch = encode(None, 0, 5, &sample("kept"));
        let burst = [
            versions_request(3, 1),
            produce(2, sentinel::ACKS_ALL, 0, &batch),
            request((9999, 0, 3), false, |_| {}),
            versions_request(3, 4),
        ]
        .concat();
        let mut client = Client::connect(fixture.address).await;
        client.send(&burst).await;
        assert_eq!(client.answer().await.0, 1);
        let (correlation, bytes) = client.answer().await;
        assert_eq!((correlation, appended(&bytes)), (2, vec![(error::NONE, 0)]));
        client.closed().await;
        let read = fixture.read(3).await;
        let found: Vec<Sent> = read.into_iter().map(|read| read.record).collect();
        assert_eq!(found, stored(5, &sample("kept")));
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_request_cut_around_an_answer_is_read_whole() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let (mut offset, mut expected) = (0, Vec::new());
        // Cut in the size prefix, in the header, and in the batch.
        for (round, cut) in [2, 9, 60].into_iter().enumerate() {
            let tag = format!("cut-{round}");
            let first = encode(None, 0, 1, &sample(&format!("{tag}-first")));
            let second = encode(None, 0, 2, &sample(&format!("{tag}-second")));
            let second = produce(2, sentinel::ACKS_ALL, 0, &second);
            client
                .send(&produce(1, sentinel::ACKS_ALL, 0, &first))
                .await;
            client.send(&second[..cut]).await;
            // The answer goes out while the next request is half read.
            let (correlation, bytes) = client.answer().await;
            assert_eq!(
                (correlation, appended(&bytes)),
                (1, vec![(error::NONE, offset)])
            );
            client.send(&second[cut..]).await;
            let (correlation, bytes) = client.answer().await;
            let base = offset + 3;
            assert_eq!(
                (correlation, appended(&bytes)),
                (2, vec![(error::NONE, base)])
            );
            offset += 6;
            expected.extend(stored(1, &sample(&format!("{tag}-first"))));
            expected.extend(stored(2, &sample(&format!("{tag}-second"))));
        }
        let read = fixture.read(expected.len()).await;
        let found: Vec<Sent> = read.into_iter().map(|read| read.record).collect();
        assert_eq!(found, expected);
    })
    .await;
}

/// A producer may take a batch that was stored as proof that those before it
/// were.
#[tokio::test(flavor = "current_thread")]
async fn nothing_is_stored_behind_a_refused_batch_until_that_comes_again() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let batch = |sequence, records: &[Sent]| {
            let producer = Producer {
                id: 7,
                epoch: 0,
                sequence,
            };
            encode(Some(producer), 0, 1, records)
        };
        let large = [Sent::value(&"v".repeat(2000))];
        let first = [Sent::value("first")];
        let (second, third) = (batch(1, &sample("second")), batch(4, &sample("third")));
        let mut client = Client::connect(fixture.address).await;
        let later = [error::LEADER_NOT_AVAILABLE, error::LEADER_NOT_AVAILABLE];
        for (first, codes) in [
            (
                batch(0, &large),
                [[error::MESSAGE_TOO_LARGE].as_slice(), &later].concat(),
            ),
            (batch(0, &first), vec![error::NONE; 3]),
        ] {
            let batches = [&first, &second, &third];
            let requests = batches.map(|batch| produce(1, sentinel::ACKS_ALL, 0, batch));
            client.send(&requests.concat()).await;
            for code in codes {
                let (_, bytes) = client.answer().await;
                assert_eq!(appended(&bytes)[0].0, code);
            }
        }
        let expected = [&first[..], &sample("second"), &sample("third")].concat();
        let read = fixture.read(expected.len()).await;
        let found: Vec<Sent> = read.into_iter().map(|read| read.record).collect();
        assert_eq!(found, stored(1, &expected));
    })
    .await;
}
