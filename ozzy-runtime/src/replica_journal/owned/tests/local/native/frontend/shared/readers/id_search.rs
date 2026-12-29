//! A start at a message ID whose search takes longer than anybody waits.

use super::*;
use crate::replicated::ReaderStart;
use ozzy_io::{Operation, simulation::JobId};

struct Search {
    harness: Harness,
    links: BrokerLinks,
    clock: SdkClock,
    writer: SharedTopicWriter,
    reader: TopicReader,
    /// The search's first read, held.
    read: JobId,
}

impl Search {
    /// Records 0 to 2, and a reader that starts at the ID of record 1. The disk
    /// holds the first read of the search for it. The journal first captures what
    /// to search, with files that it opens and closes. The search itself reads
    /// the segment that an earlier one left open.
    async fn begin() -> Self {
        let (mut harness, links, clock, _) = setup_shared_profile(&[], 1, Some((8, 8192, 4))).await;
        let mut writer = wake::open_writer(&mut harness, &links).await;
        for n in 0..3 {
            pressure::append(&mut harness, &mut writer, n).await;
        }
        harness.quiesce().await;
        let mut first = open(&mut harness, &links).await;
        let record = harness.drive(first.next(), true).await.unwrap();
        assert_eq!(record.offset, Offset::new(1));
        harness.drive(first.close(), true).await.unwrap();
        harness.quiesce().await;
        harness.readers.requests.clear();
        let mut reader = open(&mut harness, &links).await;
        let mut opened = 0;
        let mut read = None;
        until(&mut harness, &mut reader, "a read", |harness| {
            for (id, _) in harness.controller.jobs() {
                let operation = harness.controller.operation(id).unwrap();
                match operation.unprotected() {
                    Operation::Read { .. } if opened == 0 => {
                        read = Some(id);
                        continue;
                    }
                    Operation::Open { .. } | Operation::OpenDirectory { .. } => opened += 1,
                    Operation::Close { .. } => opened -= 1,
                    _ => {}
                }
                harness.controller.execute(id, Effect::Normal).unwrap();
                harness.controller.deliver(id).unwrap();
            }
            read.is_some()
        })
        .await;
        let read = read.unwrap();
        harness.held_io.insert(read);
        Self {
            harness,
            links,
            clock,
            writer,
            reader,
            read,
        }
    }

    /// Let the client's request time out and wait for the broker to take the
    /// one it sends instead.
    async fn retry(&mut self) {
        let sent = subscribes(&self.harness);
        self.clock
            .advance(self.clock.now() + Duration::from_secs(5))
            .unwrap();
        let clock = self.clock.clone();
        until(&mut self.harness, &mut self.reader, "a retry", |harness| {
            // The client waits a moment before it asks again.
            clock
                .advance(clock.now() + Duration::from_millis(1))
                .unwrap();
            subscribes(harness) > sent
        })
        .await;
    }

    fn finish_read(&mut self) {
        self.harness.held_io.remove(&self.read);
        let controller = &mut self.harness.controller;
        controller.execute(self.read, Effect::Normal).unwrap();
        controller.deliver(self.read).unwrap();
    }

    async fn shutdown(mut self) {
        let harness = &mut self.harness;
        harness.drive(self.reader.close(), true).await.unwrap();
        harness.drive(self.writer.close(), true).await.unwrap();
        harness.drive(self.links.shutdown(), true).await.unwrap();
        self.harness.shutdown().await;
    }
}

async fn open(harness: &mut Harness, links: &BrokerLinks) -> TopicReader {
    let start = TopicReaderConfig {
        start: ReaderStart::record_id(0, MessageId::from_bytes([51; 16])),
        ..Default::default()
    };
    let opened = TopicReader::open(links.clone(), "orders", start);
    harness.drive(opened, false).await.unwrap()
}

fn subscribes(harness: &Harness) -> usize {
    let requests = harness.readers.requests.iter();
    requests
        .filter(|(opcode, _)| *opcode == Opcode::Subscribe)
        .count()
}

/// Poll `reader`, which must not have a record before `done`, until then. No
/// file job runs.
async fn until(
    harness: &mut Harness,
    reader: &mut TopicReader,
    what: &str,
    mut done: impl FnMut(&mut Harness) -> bool,
) {
    let mut next = pin!(reader.next());
    let deadline = std::time::Instant::now() + SETTLE;
    loop {
        harness.pump(false);
        if done(harness) {
            return;
        }
        assert!(futures::poll!(next.as_mut()).is_pending());
        assert!(std::time::Instant::now() < deadline, "waited for {what}");
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_client_that_asks_again_joins_the_running_search() {
    let mut search = Box::pin(Search::begin()).await;
    for _ in 0..3 {
        search.retry().await;
        let jobs = search.harness.controller.jobs();
        assert_eq!(jobs.len(), 1, "a retry searches again: {jobs:?}");
    }
    search.finish_read();
    let record = search.harness.drive(search.reader.next(), true).await;
    assert_eq!(record.unwrap().offset, Offset::new(1));
    assert_eq!(subscribes(&search.harness), 4);
    Box::pin(search.shutdown()).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_client_that_missed_the_answer_gets_it_without_another_search() {
    let mut search = Box::pin(Search::begin()).await;
    search.harness.readers.drop_subscribed = true;
    search.finish_read();
    let Search {
        harness, reader, ..
    } = &mut search;
    {
        let mut next = pin!(reader.next());
        for _ in 0..200 {
            harness.pump(true);
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::task::yield_now().await;
        }
    }
    harness.quiesce().await;
    search.retry().await;
    search.harness.readers.drop_subscribed = false;
    search.retry().await;
    // No file job runs: a new search would never end.
    let record = search.harness.drive(search.reader.next(), false).await;
    assert_eq!(record.unwrap().offset, Offset::new(1));
    Box::pin(search.shutdown()).await;
}

#[tokio::test(flavor = "current_thread")]
async fn writes_continue_beside_a_search_that_ends_with_its_reader() {
    let mut search = Box::pin(Search::begin()).await;
    for n in 3..20 {
        pressure::append(&mut search.harness, &mut search.writer, n).await;
    }
    // The segments they filled get their indexes.
    for _ in 0..200 {
        search.harness.pump(true);
        tokio::task::yield_now().await;
    }
    let closing = search.reader.close();
    search.harness.drive(closing, false).await.unwrap();
    search.finish_read();
    // The search had more to read. Only files it held are closed or removed.
    for _ in 0..200 {
        let harness = &mut search.harness;
        harness.pump(false);
        for (id, _) in harness.controller.jobs() {
            let operation = harness.controller.operation(id).unwrap();
            let read = matches!(operation.unprotected(), Operation::Read { .. });
            assert!(!read, "the search goes on: {operation:?}");
            harness.controller.execute(id, Effect::Normal).unwrap();
            harness.controller.deliver(id).unwrap();
        }
        tokio::task::yield_now().await;
    }
    Box::pin(search.shutdown()).await;
}
