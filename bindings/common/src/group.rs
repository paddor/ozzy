//! Consumer-group member: a `GroupReader` and the processing tokens of the
//! records it delivered, kept by partition and offset until the caller
//! acknowledges them. Bindings acknowledge by partition and offset, so no
//! token object crosses into the language.

use crate::{Error, probe};
use ozzy::{GroupReader, GroupRecord, ProcessingToken, TopicRecord};
use std::{collections::HashMap, task::Poll};

/// A group member and its unacknowledged deliveries.
#[derive(Debug)]
pub struct Group {
    reader: Option<GroupReader>,
    tokens: HashMap<(u32, u64), ProcessingToken>,
    epochs: HashMap<u32, u64>,
}

impl Group {
    pub(crate) fn new(reader: GroupReader) -> Self {
        Self {
            reader: Some(reader),
            tokens: HashMap::new(),
            epochs: HashMap::new(),
        }
    }

    fn reader(&mut self) -> Result<&mut GroupReader, Error> {
        self.reader
            .as_mut()
            .ok_or(Error::Closed("group consumer is closed"))
    }

    /// The next record of this member's partitions.
    pub async fn next(&mut self) -> Result<TopicRecord, Error> {
        let record = self.reader()?.next().await.map_err(Error::sdk)?;
        Ok(self.keep(record))
    }

    /// A ready record, or `None` without waiting.
    pub fn try_next(&mut self) -> Result<Option<TopicRecord>, Error> {
        match probe(self.reader()?.next()) {
            Poll::Pending => Ok(None),
            Poll::Ready(record) => Ok(Some(self.keep(record.map_err(Error::sdk)?))),
        }
    }

    /// Keep the token by partition and offset. A newer assignment epoch of a
    /// partition drops the tokens of its older ones, which the group no
    /// longer accepts.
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

    /// Acknowledge the delivered record at `partition` and `offset`.
    pub fn acknowledge(&mut self, partition: u32, offset: u64) -> Result<(), Error> {
        let token = self.tokens.remove(&(partition, offset)).ok_or_else(|| {
            Error::Invalid("record is not pending acknowledgment in this group consumer".into())
        })?;
        self.reader()?.acknowledge(token).map_err(Error::sdk)?;
        Ok(())
    }

    /// The partitions this member holds now.
    pub fn partitions(&self) -> Vec<u32> {
        self.reader
            .as_ref()
            .map_or_else(Vec::new, GroupReader::partitions)
    }

    /// Leave the group; unacknowledged tokens are dropped.
    pub async fn close(&mut self) -> Result<(), Error> {
        let closed = match self.reader.take() {
            Some(reader) => reader.close().await.map_err(Error::sdk),
            None => Ok(()),
        };
        self.tokens.clear();
        closed
    }
}
