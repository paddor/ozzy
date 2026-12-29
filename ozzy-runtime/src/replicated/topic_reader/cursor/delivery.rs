//! Private delivery buffers and individual checkpoint advancement.

use super::{
    BrokerLinkError, BrokerLinks, Context, Cursor, Decoder, Duration, FrameRecords, Message,
    Offset, Publication, Replayed, TopicReaderError, TopicRecord, TopicRoutes, reader,
};
use crate::replicated::retry::classify;
use crate::transport::Frames;
use ozzy_core::live::CursorError;
use ozzy_proto::Opcode;
use ozzy_proto::nack::code;

impl Cursor {
    // Inlined into `poll`: runs once per delivered record.
    #[inline]
    pub(super) fn deliver(
        &mut self,
        links: &BrokerLinks,
        routes: &TopicRoutes,
        decoder: &mut Decoder,
    ) -> Result<Option<TopicRecord>, TopicReaderError> {
        let Some(pending) = self.staged.pending.as_mut() else {
            return Ok(None);
        };
        let started = crate::profiling::start();
        let Some(record) = pending.next(decoder, links.reader_parameters().receive)? else {
            return Ok(None);
        };
        let partition = routes
            .metadata()
            .partition(self.number)
            .ok_or(TopicReaderError::Configuration)?;
        let offset = self.next;
        self.next = self.next.checked_add(1).ok_or(BrokerLinkError::Response)?;
        if self.staged.pending_live {
            self.staged.live_records += 1;
        } else {
            self.staged.replayed_records += 1;
        }
        let record = TopicRecord {
            topic: routes.metadata().id(),
            partition: self.number,
            incarnation: partition.incarnation,
            offset: Offset::new(offset),
            message_id: record.message_id,
            payload: record.payload,
        };
        crate::profiling::finish(crate::profiling::Stage::ReaderMaterialize, started);
        Ok(Some(record))
    }

    pub(super) fn replay(
        &mut self,
        links: &BrokerLinks,
        message: &Message,
        now: Duration,
        cx: &mut Context<'_>,
    ) -> Result<(), TopicReaderError> {
        let (broker, session, selected) = self.selected.ok_or(BrokerLinkError::Session)?;
        let (_, frames) = message
            .routed_packet_bytes()
            .ok_or(BrokerLinkError::Response)?;
        let limits = links.reader_parameters().receive;
        let packet =
            ozzy_proto::decode_packet(&frames.each_ref().map(AsRef::as_ref), limits.envelope)
                .map_err(BrokerLinkError::from)?;
        if packet.envelope.session != Some(session) || packet.envelope.sender != broker {
            return Ok(());
        }
        if packet.envelope.opcode == Opcode::Nack {
            return self.replay_nack(packet, limits.envelope);
        }
        let delivery = reader::decode_records(packet, &frames[1], &frames[2], limits)
            .map_err(BrokerLinkError::from)?;
        if delivery.header.subscription != selected.subscription
            || delivery.header.source != selected.source
        {
            return Ok(());
        }
        let decision = match self.live.replayed(
            delivery.header.first_offset,
            delivery.records.len() as u64,
            now,
        ) {
            Ok(decision) => decision,
            Err(CursorError::Replay) => {
                // Data routing can lag the independent control connection.
                // Reopen exact history after a lost or reordered replay frame.
                self.reset();
                cx.waker().wake_by_ref();
                return Ok(());
            }
            Err(_) => return Err(BrokerLinkError::Response.into()),
        };
        self.wait_from(now);
        let skip = match decision {
            Replayed::Ignore => return Ok(()),
            Replayed::Deliver { skip } => skip,
            Replayed::DeliverThenHeld { skip, held } => {
                if let Some(frame) = self.staged.held.take() {
                    self.staged.ready = held.map(|skip| frame.into_batch(skip));
                }
                skip
            }
        };
        self.staged.pending = Some(
            FrameRecords::new(
                delivery.records,
                delivery.payload_encoding,
                frames[0].clone(),
            )
            .into_batch(skip),
        );
        self.staged.pending_live = false;
        cx.waker().wake_by_ref();
        Ok(())
    }

    /// A replay NACK. A retention gap fails the read, a retryable refusal
    /// reopens exact history, and anything else is a rejection.
    fn replay_nack(
        &mut self,
        packet: ozzy_proto::Packet<'_>,
        limits: ozzy_proto::EnvelopeLimits,
    ) -> Result<(), TopicReaderError> {
        let nack = ozzy_proto::nack::decode(packet, limits).map_err(BrokerLinkError::from)?;
        if nack.code == code::RETENTION_GAP
            && let Ok(earliest) = <[u8; 8]>::try_from(nack.detail)
        {
            return Err(TopicReaderError::RetentionGap {
                partition: self.number,
                earliest: Offset::new(u64::from_be_bytes(earliest)),
            });
        }
        let error = BrokerLinkError::Rejected {
            code: nack.code,
            retry: nack.retry,
            hint: None,
        };
        if classify(&error, None)?.is_none() {
            return Err(error.into());
        }
        self.reset();
        Ok(())
    }

    pub(super) fn publication(
        &mut self,
        links: &BrokerLinks,
        message: &Message,
        now: Duration,
    ) -> Result<(), TopicReaderError> {
        let (broker, session, accepted) = self.accepted.ok_or(BrokerLinkError::Session)?;
        if links.session(broker) != Some(session) {
            return Ok(());
        }
        let Some((_, frames)) = message.routed_packet_bytes() else {
            return Ok(());
        };
        let limits = links.reader_parameters().receive;
        let Ok(packet) =
            ozzy_proto::decode_packet(&frames.each_ref().map(AsRef::as_ref), limits.envelope)
        else {
            return Ok(());
        };
        if packet.envelope.sender != broker
            || reader::route_publication(packet, limits.envelope).ok() != Some(accepted.source)
        {
            return Ok(());
        }
        let Ok(delivery) = reader::decode_publication(packet, &frames[1], &frames[2], limits)
        else {
            return Ok(());
        };
        let live = self.live.replay().is_none();
        let decision = self
            .live
            .publication(
                delivery.header.first_offset,
                delivery.records.len() as u64,
                now,
            )
            .map_err(|_| BrokerLinkError::Response)?;
        self.wait_from(now);
        match decision {
            Publication::Drop => {}
            Publication::Hold => {
                self.staged.live_gaps += u64::from(live);
                self.staged.held = Some(FrameRecords::new(
                    delivery.records,
                    delivery.payload_encoding,
                    frames[0].clone(),
                ));
                // A known gap needs repair now, independent of quiet refresh.
                self.due = now;
            }
            Publication::Deliver { skip } => {
                self.staged.pending = Some(
                    FrameRecords::new(
                        delivery.records,
                        delivery.payload_encoding,
                        frames[0].clone(),
                    )
                    .into_batch(skip),
                );
                self.staged.pending_live = true;
            }
        }
        Ok(())
    }
}
