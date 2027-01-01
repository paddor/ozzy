//! One producer session on a routed broker link: prepare, send, and replay
//! requests within the negotiated window.

use crate::signal::DataSignal;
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

/// Why a session ended.
enum Failure {
    /// Select a leader and a session again, and replay from the confirmed
    /// prefix. The hint names the leader a broker knows of.
    Retry(Option<AuthorityHint>),
    /// The broker asked to try again later. It stays the destination.
    Later,
    /// The writer fails with it.
    Fatal(Error),
}

/// A framed request that the transport has not taken yet.
struct Prepared {
    message: Message,
    sent: Sent,
    /// Payload bytes on the wire, after compression.
    payload_bytes: usize,
    /// Bytes it may keep allocated until the transport releases it. The links'
    /// append budget counts these.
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

/// What the driver knows of one session. Admitted records outlive it in
/// `Driver`, so the next session replays whatever this one left unconfirmed.
struct Session {
    route: Bytes,
    window: Window,
    /// The request that the socket or the append budget refused. It goes out
    /// before any other.
    pending: Option<Prepared>,
    /// When to give up on the session. It runs while a request waits to be
    /// sent or confirmed, or a batch for memory to pack it into. Each new
    /// confirmation moves it.
    deadline: Option<std::time::Duration>,
    /// When to replay on this session, because the broker asked to try later.
    /// Nothing is sent until then.
    retry_at: Option<std::time::Duration>,
    /// The earliest request the broker refused that way. The replay waits for
    /// the confirmations of those before it.
    refused: Option<ozzy_proto::RequestId>,
    /// Most unconfirmed requests in the window.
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
        zstd_level: Option<i32>,
    ) -> Result<Self, Failure> {
        let first = shared.progress.confirmed();
        Ok(Self {
            route: Bytes::copy_from_slice(remote.as_bytes()),
            window: Window::new(first, shared.config.inflight_appends),
            pending: None,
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
                    super::compression::Compressor::new(shared.config.inflight_appends, zstd_level)
                })
                .transpose()
                .map_err(|_| Failure::Fatal(Error::AppendCompression))?,
        })
    }

    /// Send and confirm until the writer stops, which is `Ok`, or the session
    /// fails.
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
            // window costs each push one atomic swap instead of a task wake. A
            // partial batch behind an unconfirmed APPEND leaves the flag clear
            // but tells the intake what would fill it.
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
            self.wait(&work, &binding).await?;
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
        let mut incoming = std::mem::take(&mut binding.connection.buffers().incoming);
        match (binding.connection).try_recv_many_into(TURN_RECORDS, &mut incoming) {
            Ok(_) | Err(omq_tokio::Error::WouldBlock) => {}
            Err(_) => return Err(Failure::Retry(None)),
        }
        let receive_full = incoming.len() == TURN_RECORDS;
        for message in &incoming {
            self.receive(shared, binding, message)?;
        }
        incoming.clear();
        binding.connection.buffers().incoming = incoming;
        let filled = self.send_ready(shared, binding)?;
        Ok((filled, receive_full))
    }

    /// Wait for replies, admitted records while a request could be prepared,
    /// send progress of a blocked request, the response deadline, or a retry.
    async fn wait(&self, work: &DataSignal, binding: &SessionBinding<'_>) -> Result<(), Failure> {
        // Confirmations in this turn may have emptied the window. An intake
        // flag left set by a skipped drain then wakes the next turn at once.
        let wants_records = self.can_prepare();
        let retry_at = self.retry_at.filter(|_| self.replay_ready());
        tokio::select! {
            result = binding.connection.recv_ready() => {
                result.map_err(|_| Failure::Retry(None))?;
            }
            () = work.ready(), if wants_records => {}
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
        Ok(())
    }

    /// Whether a new request or record could be prepared this turn: nothing
    /// is blocked on transport and the negotiated window has room.
    fn can_prepare(&self) -> bool {
        self.retry_at.is_none()
            && self.pending.is_none()
            && self.window.requests() < self.request_capacity
    }

    /// Whether no request before the refused one still waits for its reply.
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

    /// Send requests while records, the window, and the transport allow. `true`
    /// when the turn's bound ended it, so more may be ready.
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
    ) -> Result<Option<(PayloadEncoding, Payload)>, Failure> {
        self.compressor
            .as_mut()
            .map_or(Ok(None), |compressor| {
                compressor
                    .prepare(decoded.as_slice())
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

    /// Frame the selected batch. Its records leave the intake's limits here,
    /// but stay admitted for a replay until they are confirmed.
    fn prepare(
        &mut self,
        shared: &mut super::state::Driver,
        binding: &SessionBinding<'_>,
        limits: ozzy_proto::append::DataLimits,
        decoded_payload: Payload,
    ) -> Result<Prepared, Failure> {
        // Brokers copy any prefix of held records, so scheduled ones stay raw.
        let compressed = if self.batch.scheduled(shared) {
            None
        } else {
            self.compress(&decoded_payload)?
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
        let mut buffers = binding.connection.buffers();
        let append::TurnBuffers {
            frames, metadata, ..
        } = &mut *buffers;
        // The encoder refuses what goes past the capacity it finds.
        metadata.clear();
        metadata.reserve(limits.envelope.max_metadata_bytes);
        let header = self
            .batch
            .encode(shared, request, metadata, limits)
            .map_err(Failure::Fatal)?;
        let bytes = self.batch.bytes;
        let end = self.window.next() + self.batch.records.len() as u64;
        let payload = compressed.map_or(decoded_payload, |(_, frame)| frame);
        let prepared = Prepared {
            message: frames.message(&self.route, header, metadata, payload),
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
