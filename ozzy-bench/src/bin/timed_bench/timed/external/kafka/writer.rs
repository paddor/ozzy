//! Individual SDK submissions with concurrent delivery observation and pacing.
use super::super::super::pacing::Timer;
use super::super::lane::Lane;
use super::super::{Config, Result, Value, Window, metrics};
use bytes::Bytes;
use futures::{FutureExt, StreamExt, stream::FuturesOrdered};
use ozzy_proto::MessageId;
use std::future::Future;

pub(super) async fn produce<F: Future<Output = Result<u64>>>(
    config: &Config,
    index: usize,
    window: Window,
    mut send: impl FnMut(MessageId, Bytes, u64) -> Result<F>,
) -> Result<Value> {
    let mut lane = Lane::new(config, index, window)?;
    let mut timer = lane.plan().map(|_| Timer::new()).transpose()?;
    let mut pending = FuturesOrdered::new();
    loop {
        // Completed deliveries must be observed during sparse traffic too.
        // Waiting until the queue fills would inflate latency by seconds.
        while let Some(Some(delivery)) = pending.next().now_or_never() {
            Delivery::observe(delivery, &mut lane)?;
        }
        let now = metrics::monotonic_ns();
        if lane.finished(now) {
            break;
        }
        if lane.lower_on_backlog(|| now)? {
            continue;
        }
        if pending.len() == config.args.request_records
            && let Some(delivery) = pending.next().await
        {
            Delivery::observe(delivery, &mut lane)?;
            continue;
        }
        if let (Some(plan), Some(timer)) = (lane.plan(), timer.as_mut()) {
            let due = plan.due(lane.sequence())?;
            if now < due {
                tokio::select! {
                    Some(delivery) = pending.next(), if !pending.is_empty() => Delivery::observe(delivery, &mut lane)?,
                    result = timer.wait_until(due) => result?,
                }
                continue;
            }
        }
        let start = metrics::monotonic_ns();
        let (id, payload) = lane.record(start)?;
        let sequence = lane.sequence();
        let future = send(id, payload, sequence)?;
        lane.submitted(start);
        pending.push_back(async move {
            let offset = future.await;
            Delivery {
                offset,
                start,
                sequence,
                finished: metrics::monotonic_ns(),
            }
        });
        super::cooperate(lane.sequence()).await;
    }
    while let Some(delivery) = pending.next().await {
        Delivery::observe(delivery, &mut lane)?;
    }
    lane.report()
}

/// One send outcome: the confirmed offset, the submission and completion
/// clocks, and the record sequence.
struct Delivery {
    offset: Result<u64>,
    start: u64,
    sequence: u64,
    finished: u64,
}

impl Delivery {
    /// Confirm the offset and count the completion.
    fn observe(self, lane: &mut Lane<'_>) -> Result<()> {
        lane.confirm(self.offset?, self.sequence, 1)?;
        lane.complete(self.sequence, self.start, self.finished)
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::super::pacing::Plan;
    use super::super::super::producer;
    use super::*;
    use clap::Parser;
    use std::{cell::Cell, rc::Rc, time::Duration};

    #[tokio::test]
    async fn sparse_deliveries_are_polled_before_next_arrival_and_late_arrivals_are_preserved() {
        let config = Config::new(super::super::super::super::super::Args::parse_from([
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
            "1",
            "--request-records",
            "2",
            "--records-per-second",
            "100",
            "--json-payload",
            "--external-system",
            "redpanda",
            "--external-endpoint",
            "127.0.0.1:19092",
            "--group",
            "00000000-0000-0000-0000-000000000001",
        ]))
        .unwrap();
        let start = metrics::monotonic_ns() + 10_000_000;
        let window = Window {
            start,
            measured: start,
            end: start + 80_000_000,
        };
        let plan = Plan::new(&config, window, 0).unwrap().unwrap();
        let completed = Rc::new(Cell::new(0));
        let mut sent = 0;
        let row = produce(&config, 0, window, |_, payload, sequence| {
            assert_eq!(sequence, sent);
            let generated = u64::from_be_bytes(payload[..8].try_into().unwrap());
            assert!(generated >= plan.due(sequence).unwrap());
            assert_eq!(
                payload,
                producer::payload(&config, 0, sequence, generated).unwrap()
            );
            if sequence == 1 {
                assert_eq!(completed.get(), 1, "sparse delivery was left unpolled");
            }
            sent += 1;
            let completed = Rc::clone(&completed);
            Ok(async move {
                if sequence == 1 {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                completed.set(completed.get() + 1);
                Ok(sequence)
            })
        })
        .await
        .unwrap();
        assert_eq!(sent, plan.total());
        assert_eq!(row["total"], plan.total());
        assert_eq!(
            row["scheduled_latency"][0]["bins"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .sum::<u64>(),
            plan.total()
        );
        assert!(row["last_ns"].as_u64().unwrap() > window.end);
    }
}
