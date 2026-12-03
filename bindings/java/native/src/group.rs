//! Consumer-group member: a `GroupReader` and the processing tokens of the
//! records it delivered, kept by partition and offset until Java
//! acknowledges them.
use crate::state::{Delivered, Handle, Open, Value, text};
use ozzy::{GroupReader, GroupReaderConfig, GroupRecord, ProcessingToken, TopicRecord};
use std::{
    collections::HashMap,
    future::Future,
    task::{Context, Poll, Waker},
};

#[derive(Debug)]
pub(crate) struct Group {
    reader: Option<GroupReader>,
    tokens: HashMap<(u32, u64), ProcessingToken>,
    /// Newest assignment epoch delivered per partition.
    epochs: HashMap<u32, u64>,
    pub(crate) delivered: Delivered,
}

pub(crate) async fn open(
    open: Open,
    topic: &str,
    name: &str,
    config: GroupReaderConfig,
) -> Result<Value, String> {
    let reader = GroupReader::open(open.links, topic, name, config)
        .await
        .map_err(text)?;
    Ok(Value::Handle(Box::new(Handle::Group(Box::new(Group {
        reader: Some(reader),
        tokens: HashMap::new(),
        epochs: HashMap::new(),
        delivered: Delivered::default(),
    })))))
}

impl Group {
    fn reader(&mut self) -> Result<&mut GroupReader, String> {
        self.reader
            .as_mut()
            .ok_or_else(|| "group consumer is closed".into())
    }

    pub(crate) async fn next(&mut self) -> Result<TopicRecord, String> {
        self.delivered.clear();
        let record = self.reader()?.next().await.map_err(text)?;
        Ok(self.keep(record))
    }

    /// Poll delivery once. `GroupReader::next` keeps its state when dropped.
    pub(crate) fn try_next(&mut self) -> Result<Option<TopicRecord>, String> {
        self.delivered.clear();
        let polled = {
            let next = std::pin::pin!(self.reader()?.next());
            next.poll(&mut Context::from_waker(Waker::noop()))
        };
        match polled {
            Poll::Pending => Ok(None),
            Poll::Ready(record) => Ok(Some(self.keep(record.map_err(text)?))),
        }
    }

    /// Keep the token until Java acknowledges the record. A newer assignment
    /// of a partition redelivers from its confirmed cursor, so tokens of the
    /// older one go: this bounds the map by partitions times the window.
    fn keep(&mut self, delivered: GroupRecord) -> TopicRecord {
        let GroupRecord { record, token } = delivered;
        let partition = record.partition;
        let epoch = token.identity().assignment_epoch;
        let newest = self.epochs.entry(partition).or_insert(epoch);
        if epoch > *newest {
            *newest = epoch;
            self.tokens.retain(|&(number, _), token| {
                number != partition || token.identity().assignment_epoch >= epoch
            });
        }
        self.tokens.insert((partition, record.offset.get()), token);
        record
    }

    /// Submit one processed record. Confirmation is cumulative per partition.
    pub(crate) fn acknowledge(&mut self, partition: u32, offset: u64) -> Result<(), String> {
        let token = self
            .tokens
            .remove(&(partition, offset))
            .ok_or("record is not pending acknowledgment in this group consumer")?;
        self.reader()?.acknowledge(token).map_err(text)?;
        Ok(())
    }

    pub(crate) fn partitions(&self) -> Vec<u32> {
        self.reader
            .as_ref()
            .map_or_else(Vec::new, GroupReader::partitions)
    }

    /// Let submitted acknowledgments confirm, then leave the group.
    pub(crate) async fn close(&mut self) -> Result<(), String> {
        self.delivered.clear();
        let closed = match self.reader.take() {
            Some(reader) => reader.close().await.map_err(text),
            None => Ok(()),
        };
        self.tokens.clear();
        closed
    }
}
