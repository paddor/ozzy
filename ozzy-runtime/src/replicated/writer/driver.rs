//! One producer session on a routed broker link: prepare, send, and replay
//! requests within the negotiated window.

use bytes::Bytes;
use omq_tokio::message::Payload;
use omq_tokio::{Message, TrySendError};
use ozzy_proto::append::{Authority, PayloadEncoding};
use ozzy_proto::nack::AuthorityHint;
use ozzy_proto::{Envelope, NodeId, Opcode};

use super::batch::{Batch, PayloadView, RequestView};
use super::{Error, RetryPolicy, Shared};

mod reply;
mod shared;
mod window;
use crate::replicated::broker_links::{OwnerClock as Clock, append};
pub(super) use shared::{Target, run_shared};
use window::{Sent, Window};

const TURN_RECORDS: usize = 1024;
// Scheduling is independent of request size. A one-record request must not
// force a yield after every socket send. Large indivisible requests may exceed
// this byte quantum, but always yield before preparing another request.
const TURN_BYTES: usize = 2 * 1024 * 1024;

enum Failure {
    Retry(Option<AuthorityHint>),
    /// The broker asked to try again later. It stays the destination.
    Later,
    Fatal(Error),
}

struct Prepared {
    message: Message,
    sent: Sent,
    payload_bytes: usize,
    retained_bytes: usize,
}

/// Fixed authenticated link and authority for one routed producer attempt.
struct SessionBinding<'a> {
    connection: &'a mut append::Connection,
    remote: NodeId,
    local: NodeId,
    authority: Authority,
    retry: RetryPolicy,
}

struct Session {
    route: Bytes,
    frames: crate::native_frames::ControlFrames,
    window: Window,
    pending: Option<Prepared>,
    metadata: Vec<u8>,
    incoming: Vec<Message>,
    deadline: Option<std::time::Duration>,
    retry_at: Option<std::time::Duration>,
    refused: Option<ozzy_proto::RequestId>,
    request_capacity: usize,
    clock: Clock,
    batch: Batch,
    compressor: Option<super::compression::Compressor>,
}

impl Session {
    fn new(
        shared: &Shared,
        remote: NodeId,
        clock: Clock,
        packing: super::compression::Packing,
    ) -> Result<Self, Failure> {
        let first = shared.progress.confirmed();
        Ok(Self {
            route: Bytes::copy_from_slice(remote.as_bytes()),
            frames: crate::native_frames::ControlFrames::new(shared.config.inflight_appends),
            window: Window::new(first, shared.config.inflight_appends),
            pending: None,
            metadata: Vec::with_capacity(shared.config.limits.envelope.max_metadata_bytes),
            incoming: Vec::with_capacity(TURN_RECORDS),
            deadline: None,
            retry_at: None,
            refused: None,
            request_capacity: shared.config.inflight_appends,
            clock,
            batch: Batch::new(),
            compressor: shared
                .config
                .compress_payloads
                .then(|| {
                    super::compression::Compressor::new(shared.config.inflight_appends, packing)
                })
                .transpose()
                .map_err(|_| Failure::Fatal(Error::AppendCompression))?,
        })
    }

    async fn run(
        mut self,
        shared: &mut super::state::Driver,
        mut binding: SessionBinding<'_>,
    ) -> Result<(), Failure> {
        loop {
            // A failed or closed writer leaves here. Failing marks its work, so
            // without this check every turn would find work again and never
            // yield the SDK thread to the stop or to other writers.
            if shared.stop.is_closed() {
                return Ok(());
            }
            if self.retry_at.is_some_and(|at| self.clock.now() >= at) && self.replay_ready() {
                self.restart(shared, &mut binding);
            }
            if self
                .deadline
                .is_some_and(|deadline| self.clock.now() >= deadline)
            {
                crate::profiling::event(crate::profiling::Event::SdkResponseTimeout);
                return Err(Failure::Retry(None));
            }
            let work = shared.work.clone();
            // Admitted records only matter while a transmission can be
            // prepared. Leaving the intake flag set otherwise means a full
            // window costs each push one atomic swap instead of a task wake.
            let (filled, receive_full) = if self.can_prepare() {
                work.drain(|| self.turn(shared, &mut binding))?
            } else {
                self.turn(shared, &mut binding)?
            };
            if filled || receive_full {
                // Bound executor work even when both sockets and application stay ready.
                tokio::task::yield_now().await;
                continue;
            }
            self.wait(shared, &binding).await?;
        }
    }

    /// Preserve the physical session and drain earlier confirmations before
    /// replaying the remaining prefix. Old request IDs cannot confirm the new
    /// window. Transport aliases retain their local backing charge.
    fn restart(&mut self, shared: &super::state::Driver, binding: &mut SessionBinding<'_>) {
        binding.connection.forget_requests();
        self.window = Window::new(shared.progress.confirmed(), shared.config.inflight_appends);
        self.pending = None;
        self.retry_at = None;
        self.refused = None;
        self.deadline = None;
    }

    /// Apply ready replies, then send what the window allows. Whether the
    /// send turn and the receive turn each filled their bound.
    fn turn(
        &mut self,
        shared: &mut super::state::Driver,
        binding: &mut SessionBinding<'_>,
    ) -> Result<(bool, bool), Failure> {
        match binding
            .connection
            .try_recv_many_into(TURN_RECORDS, &mut self.incoming)
        {
            Ok(_) | Err(omq_tokio::Error::WouldBlock) => {}
            Err(_) => return Err(Failure::Retry(None)),
        }
        let incoming = std::mem::take(&mut self.incoming);
        let receive_full = incoming.len() == TURN_RECORDS;
        for message in &incoming {
            self.receive(shared, binding, message)?;
        }
        self.incoming = incoming;
        self.incoming.clear();
        let filled = self.send_ready(shared, binding)?;
        Ok((filled, receive_full))
    }

    /// Wait for replies, admitted records while a request could be prepared,
    /// send progress of a blocked request, the response deadline, or a retry.
    async fn wait(
        &mut self,
        shared: &super::state::Driver,
        binding: &SessionBinding<'_>,
    ) -> Result<(), Failure> {
        // Confirmations in this turn may have emptied the window. An intake
        // flag left set by a skipped drain then wakes the next turn at once.
        let wants_records = self.can_prepare();
        let retry_at = self.retry_at.filter(|_| self.replay_ready());
        // Only measure a downstream stall when an APPEND is ready to send,
        // or admitted input is waiting for a full confirmation window.
        let stalled = self
            .compressor
            .as_mut()
            .and_then(super::compression::Compressor::feedback)
            .filter(|_| {
                self.retry_at.is_none()
                    && (self.pending.is_some()
                        || (!wants_records && shared.next_sequence() > self.window.next()))
            })
            .map(|feedback| (feedback, std::time::Instant::now()));
        tokio::select! {
            result = binding.connection.recv_ready() => {
                result.map_err(|_| Failure::Retry(None))?;
            }
            () = shared.work.ready(), if wants_records => {}
            () = async {
                match &self.pending {
                    Some(pending) => binding.connection.wait_send_progress_for(&pending.message).await,
                    None => std::future::pending().await,
                }
            } => {}
            () = self.clock.until_due(self.deadline) => {
                crate::profiling::event(crate::profiling::Event::SdkResponseTimeout);
                return Err(Failure::Retry(None));
            },
            () = self.clock.until_due(retry_at) => {},
        }
        if let Some((feedback, start)) = stalled {
            feedback.blocked(start.elapsed());
        }
        Ok(())
    }

    /// Whether a new request or record could be prepared this turn: nothing
    /// is blocked on transport and the negotiated window has room.
    fn can_prepare(&self) -> bool {
        self.retry_at.is_none()
            && self.pending.is_none()
            && self.window.requests() < self.request_capacity
    }

    fn replay_ready(&self) -> bool {
        self.refused.is_none_or(|id| !self.window.has_prior(id))
    }

    /// Replay after the initial backoff, unless a replay is already due.
    fn back_off(&mut self, retry: &RetryPolicy) {
        self.retry_at
            .get_or_insert_with(|| self.clock.now().saturating_add(retry.initial_backoff));
    }

    /// Start the response deadline unless one is already running.
    fn arm_deadline(&mut self, retry: &RetryPolicy) {
        self.deadline
            .get_or_insert_with(|| self.clock.now().saturating_add(retry.response_timeout));
    }

    fn send_ready(
        &mut self,
        shared: &mut super::state::Driver,
        binding: &mut SessionBinding<'_>,
    ) -> Result<bool, Failure> {
        if self.retry_at.is_some() {
            return Ok(false);
        }
        // The session was negotiated before this owner started sending.
        let parameters = binding
            .connection
            .parameters()
            .ok_or(Failure::Retry(None))?;
        let limits = shared.config.limits.intersection(parameters.receive);
        let mut sent_records = 0;
        let mut sent_bytes = 0;
        while sent_records < TURN_RECORDS {
            let pending = match self.pending.take() {
                Some(pending) => Some(pending),
                None => self.next_request(shared, binding, limits)?,
            };
            let Some(mut pending) = pending else {
                return Ok(false);
            };
            let records = (pending.sent.end - self.window.next()) as usize;
            let outgoing = append::Outgoing {
                id: pending.sent.id,
                end: pending.sent.end,
                records,
                retained_bytes: pending.retained_bytes,
            };
            match binding.connection.try_send(pending.message, outgoing) {
                Ok(()) => {
                    pending.sent.admitted_at = crate::profiling::start();
                    shared
                        .stats
                        .record(records, pending.payload_bytes, self.window.requests() + 1);
                    sent_records += records;
                    sent_bytes += pending.payload_bytes;
                    self.window.sent(pending.sent);
                    self.arm_deadline(&binding.retry);
                    if sent_bytes >= TURN_BYTES {
                        return Ok(true);
                    }
                }
                Err(TrySendError::Full(message)) => {
                    pending.message = message;
                    self.pending = Some(pending);
                    return Ok(false);
                }
                Err(TrySendError::Error(error @ omq_tokio::Error::Config(_))) => {
                    return Err(Failure::Fatal(Error::Transport(error)));
                }
                Err(TrySendError::Error(_) | TrySendError::Closed) => {
                    return Err(Failure::Retry(None));
                }
            }
        }
        Ok(true)
    }

    /// The encoded form of a request body when compression is on and it is
    /// smaller; `None` sends the body raw.
    fn compress(
        &mut self,
        decoded: &Payload,
        sample_input: impl FnOnce(i32) -> bool,
    ) -> Result<Option<(PayloadEncoding, Payload)>, Failure> {
        self.compressor
            .as_mut()
            .map_or(Ok(None), |compressor| {
                compressor
                    .prepare(decoded.as_slice(), sample_input)
                    .map(|packed| packed.map(|frame| (compressor.encoding(), frame)))
            })
            .map_err(|_| Failure::Fatal(Error::AppendCompression))
    }

    /// Select, pack, and frame the next request, if the window and queue allow.
    fn next_request(
        &mut self,
        shared: &mut super::state::Driver,
        binding: &SessionBinding<'_>,
        limits: ozzy_proto::append::DataLimits,
    ) -> Result<Option<Prepared>, Failure> {
        // A partially confirmed request still occupies one slot. A
        // transport-blocked prepared request reserves the next slot;
        // neither queue admission nor partial confirmations release it.
        if self.window.requests() >= self.request_capacity {
            return Ok(None);
        }
        let next = self.window.next();
        let in_flight = self.window.requests() != 0;
        if !self
            .batch
            .select(next, limits, in_flight, shared)
            .map_err(Failure::Fatal)?
        {
            if self.batch.waiting_for_payload {
                // A revisited route can still own old packed frames.
                // Keep failure detection active while waiting for OMQ
                // to release them, so other brokers remain reachable.
                self.arm_deadline(&binding.retry);
            }
            return Ok(None);
        }
        let Some(decoded_payload) = self.batch.take_payload() else {
            return Ok(None);
        };
        self.prepare(shared, binding, limits, decoded_payload)
            .map(Some)
    }

    fn prepare(
        &mut self,
        shared: &mut super::state::Driver,
        binding: &SessionBinding<'_>,
        limits: ozzy_proto::append::DataLimits,
        decoded_payload: Payload,
    ) -> Result<Prepared, Failure> {
        // Brokers copy any prefix of held records, so scheduled ones stay raw.
        let end = self.window.next() + self.batch.records.len() as u64;
        let compressed = if self.batch.scheduled(shared) {
            None
        } else {
            self.compress(&decoded_payload, |level| {
                shared.stats.adaptive_encode(level);
                shared.next_sequence() > end
            })?
        };
        let (payload_encoding, encoded_payload_bytes) = compressed.as_ref().map_or(
            (PayloadEncoding::Raw, decoded_payload.len()),
            |(encoding, encoded)| (*encoding, encoded.len()),
        );
        let id = binding
            .connection
            .next_request()
            .map_err(|error| Failure::Fatal(error.into()))?;
        let request = RequestView {
            envelope: Envelope {
                opcode: Opcode::Append,
                response: false,
                request_id: Some(id),
                sender: binding.local,
                session: binding.connection.session(),
            },
            authority: binding.authority,
            payload: PayloadView {
                decoded: decoded_payload.as_slice(),
                encoding: payload_encoding,
                encoded_bytes: encoded_payload_bytes,
            },
        };
        let header = self
            .batch
            .encode(shared, request, &mut self.metadata, limits)
            .map_err(Failure::Fatal)?;
        let bytes = self.batch.bytes;
        let payload = compressed.map_or(decoded_payload, |(_, frame)| frame);
        let prepared = Prepared {
            message: self
                .frames
                .message(&self.route, header, &self.metadata, payload),
            sent: Sent {
                id,
                start: self.window.next(),
                end,
                bytes,
                admitted_at: None,
            },
            payload_bytes: encoded_payload_bytes,
            // Packing and compression vectors retain growth capacity. A pooled
            // control view can retain a whole 64 KiB chunk.
            retained_bytes: shared.config.transport_backing_bytes(),
        };
        shared.stage(end);
        self.batch.records.clear();
        self.arm_deadline(&binding.retry);
        Ok(prepared)
    }
}
