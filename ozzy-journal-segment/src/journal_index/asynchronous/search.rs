//! Lookup of a message ID or an append time across a captured journal.

use super::super::{
    JournalIndexError as Error, Offset,
    seek::{IdSearch, SCAN_BYTES, SeekOrder, SeekQuery},
};
use super::Snapshot;
use crate::{
    IndexCatalogError, IndexSource, OperationLocation, cooperative::Budget,
    reader::asynchronous::ExtentReader,
};
use ozzy_proto::MessageId;
use std::ops::Range;

impl Snapshot {
    /// The oldest or newest visible record with `id`. This reads the records of
    /// every batch between that end of the history and the match whose ID range
    /// includes `id`: few for a generated ID, all of them for a random one.
    /// Caller-held deletion pins preserve exact files throughout this lookup.
    pub async fn find_id(
        &self,
        query: SeekQuery,
        id: MessageId,
        order: SeekOrder,
    ) -> Result<Option<Offset>, Error> {
        let search = IdSearch {
            query: self.captured(query),
            id,
            order,
        };
        let mut budget = Budget::default();
        let active = self.active.iter().map(|active| active.source());
        let mut sources = self.sealed.sources().iter().copied().chain(active);
        while let Some(source) = order.next(&mut sources) {
            let found = self.find_id_in(source, search, &mut budget).await?;
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    async fn find_id_in(
        &self,
        source: IndexSource,
        search: IdSearch,
        budget: &mut Budget,
    ) -> Result<Option<Offset>, Error> {
        if source.first_op_number > search.query.through {
            return Ok(None);
        }
        // Rolls, metadata, and barriers never queue behind these reads.
        let access = self.access.bulk();
        let mut rows = None;
        loop {
            budget.charge(SCAN_BYTES).await;
            let locations = self.id_candidates(source, search, &mut rows).await?;
            if !locations.is_empty() {
                let reader = ExtentReader {
                    access: &access,
                    ..self.reader(source)?
                };
                let operations = reader.operations(&locations).await?;
                let mut operations = operations.into_iter();
                while let Some(operation) = search.order.next(&mut operations) {
                    let found = search.matching(&operation, self.operations)?;
                    if found.is_some() {
                        return Ok(found);
                    }
                    budget.charge(operation.body.len()).await;
                }
            }
            if rows.as_ref().is_none_or(Range::is_empty) {
                return Ok(None);
            }
        }
    }

    /// The next operations of one segment to read. `rows` starts with all batch
    /// rows of the segment and keeps those left.
    async fn id_candidates(
        &self,
        source: IndexSource,
        search: IdSearch,
        rows: &mut Option<Range<usize>>,
    ) -> Result<Vec<OperationLocation>, Error> {
        let partition = Some(search.query.partition);
        let all = |held, count| if held == partition { 0..count } else { 0..0 };
        if let Some(active) = self.active.as_ref().filter(|it| it.source() == source) {
            let batches = active.batches();
            let rows = rows.get_or_insert(all(active.partition(), batches.len()));
            return search
                .candidates(
                    rows,
                    |at| batches.get(at).copied(),
                    |number| active.find_operation_number(number),
                )
                .ok_or(Error::InconsistentActiveIndex);
        }
        self.sealed
            .with_source(source, |index| {
                let view = index.view();
                let rows = rows.get_or_insert(all(view.partition(), view.batch_count()));
                Ok(search.candidates(
                    rows,
                    |at| view.batch(at),
                    |number| view.find_operation_number(number),
                ))
            })
            .await?
            .ok_or_else(|| IndexCatalogError::InconsistentIndex.into())
    }

    /// The first visible record of the first batch appended at `timestamp` or
    /// later, in offset order. Reads no records.
    pub async fn find_time(
        &self,
        query: SeekQuery,
        timestamp: u64,
    ) -> Result<Option<Offset>, Error> {
        let query = self.captured(query);
        let mut budget = Budget::default();
        for source in self.sealed.sources() {
            if source.first_op_number > query.through {
                break;
            }
            let found = self
                .sealed
                .with_source(*source, |index| {
                    let find = |partition, offset| index.find_offset(partition, offset);
                    let heads = index.view().batch_heads();
                    Ok(Some(query.timestamp_offset(timestamp, heads, find)))
                })
                .await?;
            if let Some(Some(found)) = found {
                return Ok(Some(found));
            }
            budget.charge(4096).await;
        }
        Ok(self.active.as_ref().and_then(|active| {
            let find = |partition, offset| active.find_offset(partition, offset);
            query.timestamp_offset(timestamp, active.batch_heads(), find)
        }))
    }

    /// `query` within this capture.
    fn captured(&self, query: SeekQuery) -> SeekQuery {
        SeekQuery {
            through: query.through.min(self.through.op_number),
            ..query
        }
    }
}
