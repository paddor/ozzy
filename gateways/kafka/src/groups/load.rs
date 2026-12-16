//! Reading a groups-topic partition back into a coordinator.

use super::{record, topic};
use crate::coordinator::{Coordinator, Limits};
use bytes::Bytes;
use ozzy::{BrokerLinks, ReaderStart, TopicReader, TopicReaderConfig};
use tokio::time::Instant;

/// Read partition `number` from its first record to the end it had when
/// the read began, into a coordinator bounded by `limits`.
pub(super) async fn read(
    links: BrokerLinks,
    number: u32,
    limits: Limits,
) -> Result<Coordinator, String> {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        partitions: Some(vec![number]),
        ..TopicReaderConfig::default()
    };
    let failed = |failure: &dyn std::fmt::Display| failure.to_string();
    let mut reader = TopicReader::open(links, topic::NAME, config)
        .await
        .map_err(|failure| failed(&failure))?;
    reader
        .subscribed()
        .await
        .map_err(|failure| failed(&failure))?;
    let position = reader.position(number).ok_or("no position")?;
    let mut coordinator = Coordinator::new(limits);
    let now = Instant::now();
    let mut next = position.start.get();
    while next < position.end.get() {
        let read = reader.next().await.map_err(|failure| failed(&failure))?;
        next = read.offset.get().saturating_add(1);
        let parts = read.payload.as_slice();
        let bytes = parts.iter().map(Bytes::len).sum::<usize>() as u64;
        match record::read(parts) {
            Ok(Some((key, value))) => coordinator.load(now, &key, value, bytes),
            Ok(None) => coordinator.skip(bytes),
            Err(_) => {
                eprintln!(
                    "ozzy-kafka: topic {} partition {number} offset {next}: damaged record skipped",
                    topic::NAME,
                );
                coordinator.skip(bytes);
            }
        }
    }
    Ok(coordinator)
}
