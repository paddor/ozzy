//! One Iggy request at a time. Scheduled arrivals keep their clock while an
//! earlier request waits; batches drain due records without intentional linger.
use super::super::super::pacing::Timer;
use super::super::lane::Lane;
use super::super::{Config, Result, Value, Window, error, metrics, producer};
use iggy::prelude::{IggyMessage, SendMessagesResponse};

pub(super) async fn produce(
    config: &Config,
    lane: usize,
    window: Window,
    send: impl AsyncFnMut(&mut [IggyMessage]) -> Result<SendMessagesResponse>,
) -> Result<Value> {
    let mut timer = config.args.scheduled().then(Timer::new).transpose()?;
    let clock = Clock {
        now: metrics::monotonic_ns,
        wait_until: async |due| match timer.as_mut() {
            Some(timer) => timer.wait_until(due).await,
            None => Err(error("an unpaced Iggy lane has no arrival timer")),
        },
    };
    produce_with_clock(config, lane, window, send, clock).await
}

/// Where a lane reads the time and waits for an arrival.
struct Clock<N, W> {
    now: N,
    wait_until: W,
}

async fn produce_with_clock<N: Fn() -> u64, W: AsyncFnMut(u64) -> Result<()>>(
    config: &Config,
    lane: usize,
    window: Window,
    mut send: impl AsyncFnMut(&mut [IggyMessage]) -> Result<SendMessagesResponse>,
    mut clock: Clock<N, W>,
) -> Result<Value> {
    let mut lane = Lane::new(config, lane, window)?;
    let mut request = Request::new(config.args.request_records);
    loop {
        request.messages.clear();
        request.starts.clear();
        if lane.exhausted() {
            break;
        }
        if lane.lower_on_backlog(&clock.now)? {
            continue;
        }
        if let Some(plan) = lane.plan() {
            (clock.wait_until)(plan.due(lane.sequence())?).await?;
        }
        let first = lane.sequence();
        request.fill(&mut lane, &clock.now)?;
        if request.messages.is_empty() {
            break;
        }
        // Do not cancel/recreate a send when another scheduled arrival becomes
        // due. Iggy's SDK serializes sends on the connection until its reply.
        let reply = send(&mut request.messages).await?;
        accept(&mut lane, &reply, first, request.starts.len())?;
        let complete = (clock.now)();
        for (sequence, &start) in (first..).zip(&request.starts) {
            lane.complete(sequence, start, complete)?;
        }
    }
    lane.report()
}

/// The request being built, reused for the whole run.
struct Request {
    records: usize,
    messages: Vec<IggyMessage>,
    /// When each message was generated.
    starts: Vec<u64>,
    /// Unpaced lanes read the clock once per quantum, as the native writer
    /// lane does; paced lanes need every record's own clock. Every record
    /// gets its own body.
    start: u64,
}

impl Request {
    fn new(records: usize) -> Self {
        Self {
            records,
            messages: Vec::with_capacity(records),
            starts: Vec::with_capacity(records),
            start: 0,
        }
    }

    /// Add due records up to the request size. Stops at the arrival limit,
    /// at a record not due yet, or, unpaced, at the window end.
    fn fill(&mut self, lane: &mut Lane<'_>, now: &impl Fn() -> u64) -> Result<()> {
        while self.messages.len() < self.records {
            if lane.plan().is_some() || lane.sequence().is_multiple_of(producer::CLOCK_QUANTUM) {
                self.start = now();
            }
            let start = self.start;
            if lane.finished(start) {
                break;
            }
            if lane.lower_on_backlog(|| start)? {
                continue;
            }
            if let Some(plan) = lane.plan()
                && start < plan.due(lane.sequence())?
            {
                break;
            }
            let (id, payload) = lane.record(start)?;
            self.messages.push(
                IggyMessage::builder()
                    .id(u128::from_be_bytes(*id.as_bytes()))
                    .payload(payload)
                    .build()?,
            );
            self.starts.push(start);
            lane.submitted(start);
        }
        Ok(())
    }
}

/// Accept the one confirmation of the request that began at record `first`.
fn accept(
    lane: &mut Lane<'_>,
    reply: &SendMessagesResponse,
    first: u64,
    records: usize,
) -> Result<()> {
    let [reply] = reply.confirmations.as_slice() else {
        return Err("Iggy must confirm each request once".into());
    };
    if reply.partition_id != lane.partition() as u32 {
        return Err("Iggy confirmed another partition".into());
    }
    lane.confirm(reply.base_offset, first, records)
}

#[cfg(test)]
mod tests {
    use super::super::super::super::pacing::Plan;
    use super::super::super::config;
    use super::*;
    use clap::Parser;
    use iggy::prelude::SendMessagesConfirmationResponse;

    fn configuration(request_records: &str) -> Config {
        Config::new(super::super::super::super::super::Args::parse_from([
            "bench",
            "--external-policy",
            "buffered",
            "--processes",
            "--network-ingress",
            "--streaming",
            "--duration",
            "0.08",
            "--warmup",
            "0",
            "--window",
            "3",
            "--request-records",
            request_records,
            "--records-per-second",
            "100",
            "--json-payload",
            "--external-system",
            "iggy",
            "--external-endpoint",
            "127.0.0.1:18090",
            "--group",
            "00000000-0000-0000-0000-000000000001",
        ]))
        .unwrap()
    }

    fn reply(lane: usize, offset: u64) -> SendMessagesResponse {
        SendMessagesResponse {
            confirmations: vec![SendMessagesConfirmationResponse {
                stream_id: 1,
                topic_id: 1,
                partition_id: lane as u32,
                base_offset: offset,
            }],
        }
    }

    #[tokio::test]
    async fn sparse_batches_never_wait_to_fill_and_late_arrivals_drain_with_original_clocks() {
        let config = configuration("2");
        let start = 10_000_000_000;
        let clock = std::cell::Cell::new(start);
        let window = Window {
            start,
            measured: start,
            end: start + 80_000_000,
        };
        let lane = 1;
        let plan = Plan::new(&config, window, lane).unwrap().unwrap();
        let group = config::group(&config.args).unwrap();
        let mut sequence = 0;
        let mut batches = Vec::new();
        let row = produce_with_clock(
            &config,
            lane,
            window,
            async |messages| {
                let first = sequence;
                batches.push(messages.len());
                for message in messages.iter() {
                    let generated = u64::from_be_bytes(message.payload[..8].try_into().unwrap());
                    assert!(generated >= plan.due(sequence).unwrap());
                    assert_eq!(
                        message.header.id,
                        u128::from_be_bytes(*config::message_id(group, lane, sequence).as_bytes())
                    );
                    assert_eq!(
                        message.payload,
                        producer::payload(&config, lane, sequence, generated).unwrap()
                    );
                    if first > 0 {
                        assert!(generated > window.end);
                    }
                    sequence += 1;
                }
                if first == 0 {
                    assert_eq!(
                        messages.len(),
                        1,
                        "must send the first due record immediately"
                    );
                    clock.set(window.end + 10_000_000);
                }
                Ok(reply(lane, first))
            },
            Clock {
                now: || clock.get(),
                wait_until: async |due| {
                    clock.set(clock.get().max(due));
                    Ok(())
                },
            },
        )
        .await
        .unwrap();
        assert_eq!(batches, [1, 2]);
        assert_eq!(row["total"], plan.total());
        let samples = |pointer: &str| {
            row.pointer(pointer).unwrap()["bins"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .sum::<u64>()
        };
        assert_eq!(samples("/scheduled_latency/0"), 3);
        assert_eq!(samples("/scheduling_lag/0"), 3);
        assert_eq!(samples("/latency"), 1);
    }

    /// Every clock read costs the measured lane time and sets what it reports.
    #[tokio::test]
    async fn lanes_read_the_clock_only_where_a_record_or_reply_needs_it() {
        async fn trace(config: &Config) -> (String, Value) {
            let start = 10_000_000_000;
            let window = Window {
                start,
                measured: start,
                end: start + 80_000_000,
            };
            let clock = std::cell::Cell::new(start);
            let trace = std::cell::RefCell::new(String::new());
            let mut sent = 0;
            let row = produce_with_clock(
                config,
                0,
                window,
                async |messages| {
                    trace.borrow_mut().push('s');
                    trace.borrow_mut().push_str(&messages.len().to_string());
                    sent += messages.len() as u64;
                    Ok(reply(0, sent - messages.len() as u64))
                },
                Clock {
                    now: || {
                        trace.borrow_mut().push('n');
                        clock.replace(clock.get() + 9_000_000)
                    },
                    wait_until: async |due| {
                        trace.borrow_mut().push('w');
                        clock.set(clock.get().max(due));
                        Ok(())
                    },
                },
            )
            .await
            .unwrap();
            (trace.into_inner(), row)
        }
        let paced = configuration("2");
        // n reads the clock, w waits for an arrival, s sends that many records.
        // Backlog, wait, one read per candidate record, send, one per reply.
        let (reads, row) = trace(&paced).await;
        assert_eq!(reads, "nwnns1nnwnns1nnwnns1n");
        assert_eq!(row["total"], 3);
        let mut unpaced = configuration("48").args;
        unpaced.records_per_second = None;
        let (reads, row) = trace(&Config::new(unpaced).unwrap()).await;
        // One read per 64 records and one per reply; the last finds the end.
        assert_eq!(reads, "ns48nns48nns48ns48nns48nns16nn");
        assert_eq!(row["total"], 256);
    }

    #[tokio::test]
    async fn shared_partition_confirmations_allow_gaps_but_reject_overlapping_ranges() {
        let mut config = configuration("1");
        config.args.native.partitions = Some(1);
        config.args.reader_workers = Some(1);
        let config = Config::new(config.args).unwrap();
        for offsets in [[3, 8, 12], [3, 3, 12]] {
            let start = 10_000_000_000;
            let clock = std::cell::Cell::new(start);
            let window = Window {
                start,
                measured: start,
                end: start + 80_000_000,
            };
            let mut sent = 0;
            let result = produce_with_clock(
                &config,
                0,
                window,
                async |messages| {
                    assert_eq!(messages.len(), 1);
                    let confirmation = reply(0, offsets[sent]);
                    sent += 1;
                    clock.set(window.end + 10_000_000);
                    Ok(confirmation)
                },
                Clock {
                    now: || clock.get(),
                    wait_until: async |due| {
                        clock.set(clock.get().max(due));
                        Ok(())
                    },
                },
            )
            .await;
            if offsets[1] == 3 {
                assert!(result.is_err());
            } else {
                let row = result.unwrap();
                assert_eq!(row["total"], 3);
                assert_eq!(row["partition"], 0);
                assert_eq!(
                    row["confirmed_partition_offset_range"],
                    serde_json::json!([3, 12])
                );
            }
        }
    }

    #[tokio::test]
    async fn invalid_confirmations_and_excess_backlog_never_publish_a_result() {
        let config = configuration("1");
        let start = metrics::monotonic_ns().saturating_sub(1_000_000);
        let window = Window {
            start,
            measured: start,
            end: start + 80_000_000,
        };
        for bad in [
            reply(0, 1),
            reply(1, 0),
            SendMessagesResponse {
                confirmations: vec![],
            },
        ] {
            assert!(
                produce(&config, 0, window, async |_| Ok(bad.clone()))
                    .await
                    .is_err()
            );
        }
        let start = metrics::monotonic_ns() - 1_500_000_000;
        let window = Window {
            start,
            measured: start,
            end: start + 2_000_000_000,
        };
        let error = produce(&config, 0, window, async |_| {
            panic!("must reject backlog before sending")
        })
        .await
        .unwrap_err();
        assert!(error.to_string().contains("scheduled backlog exceeded"));
    }
}
