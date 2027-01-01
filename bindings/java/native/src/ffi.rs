//! Unsafe boundary only. Java owns exclusive mutable leases and reachability fences.
//! Handles are opaque Box pointers. Input/output views live for the downcall;
//! record payload views live until the next exclusive consumer call.
#![allow(non_snake_case)]
#![allow(unsafe_code)]
use crate::{
    execution::{self, Lease},
    input::{self, Inputs},
    state::{Flush, Handle, Request},
    values,
};
use jni::{
    JNIEnv,
    objects::{JByteArray, JClass, JLongArray, JObject, JObjectArray, JString},
    sys::{jbyteArray, jlong, jlongArray},
};
use ozzy::{RecordInput, SharedTopicPendingRecord, SharedTopicWriter, TopicReader, TopicRecord};
use ozzy_bindings::Error;
use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, Instant},
};
#[cfg(not(target_pointer_width = "64"))]
compile_error!("Ozzy Java requires a 64-bit JVM");

/// Run a JNI call's `work`. A failure or panic becomes a pending Java exception
/// and the default value.
fn boundary<T: Default>(
    env: &mut JNIEnv<'_>,
    work: impl FnOnce(&mut JNIEnv<'_>) -> Result<T, Error>,
) -> T {
    match catch_unwind(AssertUnwindSafe(|| work(env))) {
        Ok(Ok(value)) => value,
        result => {
            let error = match result {
                Ok(Err(error)) => error,
                _ => Error::sdk("native adapter panicked"),
            };
            let class = match error {
                Error::Closed(_) => "io/ozzy/ClosedException",
                Error::Invalid(_) => "java/lang/IllegalArgumentException",
                Error::Sdk(_) => "io/ozzy/OzzyException",
            };
            if !env.exception_check().unwrap_or(true) {
                let _ = env.throw_new(class, error.to_string());
            }
            T::default()
        }
    }
}

#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_open(
    mut env: JNIEnv<'_>,
    _: JClass<'_>,
    future: JObject<'_>,
    addresses: JObjectArray<'_>,
    ids: JLongArray<'_>,
    settings: JLongArray<'_>,
    key_file: JString<'_>,
) -> jlong {
    boundary(&mut env, |env| {
        let target = input::target(env, &addresses, &ids, &key_file)?;
        let config = input::config(env, target, &settings)?;
        let future = env.new_global_ref(future).map_err(Error::sdk)?;
        execution::start(
            Lease::new(env, future, None)?,
            Request::Connect(Box::new(config)),
        )
    })
}
#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_start(
    mut env: JNIEnv<'_>,
    _: JClass<'_>,
    pointer: jlong,
    op: i32,
    future: JObject<'_>,
    topic: JString<'_>,
    options: JLongArray<'_>,
    parts: JObjectArray<'_>,
    key: JByteArray<'_>,
    id: JLongArray<'_>,
    identity: JByteArray<'_>,
) -> jlong {
    boundary(&mut env, |env| {
        let request = match op {
            // SAFETY: Java keeps the observer reachable through this call.
            6 => Request::Confirm(unsafe { pending_clone(pointer) }),
            // SAFETY: Java's lease spans this call. The captured flush borrows
            // nothing, so the producer's lease ends when the call returns.
            4 => match unsafe { &*(pointer as *const Handle) } {
                Handle::Producer(Some(writer)) => Request::Flush(Flush(Box::pin(writer.flush()))),
                _ => return Err(Error::Closed("producer is closed")),
            },
            _ => {
                // SAFETY: Java's lease spans this call. Opens clone the shared
                // links, so the client's lease ends when the call returns.
                let open = match op {
                    1 | 2 => match unsafe { &*(pointer as *const Handle) } {
                        Handle::Client(client) => Some(client.open()?),
                        _ => return Err(Error::sdk("not a client")),
                    },
                    _ => None,
                };
                input::request(
                    env,
                    op,
                    &Inputs {
                        topic,
                        options,
                        parts,
                        key,
                        id,
                        identity,
                    },
                    open,
                )?
            }
        };
        let future = env.new_global_ref(future).map_err(Error::sdk)?;
        // SAFETY: Java's atomic lease excludes close, GC, and other mutable calls.
        let handle = if matches!(op, 1 | 2 | 4 | 6) {
            None
        } else {
            Some(unsafe { Box::from_raw(pointer as *mut Handle) })
        };
        execution::start(Lease::new(env, future, handle)?, request)
    })
}
#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_group(
    mut env: JNIEnv<'_>,
    _: JClass<'_>,
    pointer: jlong,
    future: JObject<'_>,
    topic: JString<'_>,
    group: JString<'_>,
    options: JLongArray<'_>,
) -> jlong {
    boundary(&mut env, |env| {
        // SAFETY: Java's lease spans this call. The open clones the shared
        // links, so the client's lease ends when the call returns.
        let Handle::Client(client) = (unsafe { &*(pointer as *const Handle) }) else {
            return Err(Error::sdk("not a client"));
        };
        let request = input::group(env, client.open()?, &topic, &group, &options)?;
        let future = env.new_global_ref(future).map_err(Error::sdk)?;
        execution::start(Lease::new(env, future, None)?, request)
    })
}
#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_cancel(
    _: JNIEnv<'_>,
    _: JClass<'_>,
    pointer: jlong,
) {
    if pointer != 0 {
        // SAFETY: NativeFuture exchanges its token with zero exactly once.
        unsafe { Box::from_raw(pointer as *mut tokio::task::AbortHandle) }.abort();
    }
}
#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_release(
    mut env: JNIEnv<'_>,
    _: JClass<'_>,
    pointer: jlong,
) {
    boundary(&mut env, |_| {
        if pointer != 0 {
            // SAFETY: Java consumes the pointer once after exclusive operations release it.
            drop(unsafe { Box::from_raw(pointer as *mut Handle) });
        }
        Ok(())
    });
}
#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_addresses(
    mut env: JNIEnv<'_>,
    _: JClass<'_>,
) -> jlongArray {
    boundary(&mut env, |env| {
        let addresses = [
            try_send as *const () as i64,
            try_next as *const () as i64,
            try_confirmed as *const () as i64,
            try_send_parts as *const () as i64,
            release_pending as *const () as i64,
            try_acknowledge as *const () as i64,
            wait_next as *const () as i64,
        ];
        let array = env
            .new_long_array(i32::try_from(addresses.len()).map_err(Error::sdk)?)
            .map_err(Error::sdk)?;
        env.set_long_array_region(&array, 0, &addresses)
            .map_err(Error::sdk)?;
        Ok(array.into_raw())
    })
}
#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_inspect(
    mut env: JNIEnv<'_>,
    _: JClass<'_>,
    pointer: jlong,
    kind: i32,
) -> jlongArray {
    boundary(&mut env, |env| {
        // SAFETY: Exclusive Java lease spans this immutable inspection.
        let handle = unsafe { &*(pointer as *const Handle) };
        let words = match (handle, kind) {
            (Handle::Producer(Some(writer)), 0) => {
                vec![i64::try_from(writer.metadata().partition_count()).map_err(Error::sdk)?]
            }
            (Handle::Consumer(c), 1) => {
                let checkpoint = c.reader.checkpoint();
                let mut words = values::uuid(checkpoint.topic.as_bytes())
                    .map(u64::cast_signed)
                    .to_vec();
                for (part, offset) in checkpoint.positions {
                    words.extend([i64::from(part), offset.get().cast_signed()]);
                }
                words
            }
            (Handle::Group(g), 3) => g.member.partitions().into_iter().map(i64::from).collect(),
            (Handle::Consumer(c), 2) => {
                let s = c.reader.stats();
                vec![
                    s.live_records.cast_signed(),
                    s.replayed_records.cast_signed(),
                    s.live_gaps.cast_signed(),
                ]
            }
            _ => return Err(Error::Closed("closed or incompatible native handle")),
        };
        let array = env
            .new_long_array(i32::try_from(words.len()).map_err(Error::sdk)?)
            .map_err(Error::sdk)?;
        env.set_long_array_region(&array, 0, &words)
            .map_err(Error::sdk)?;
        Ok(array.into_raw())
    })
}
#[unsafe(no_mangle)]
pub(crate) extern "system" fn Java_io_ozzy_Native_identity(
    mut env: JNIEnv<'_>,
    _: JClass<'_>,
    pointer: jlong,
) -> jbyteArray {
    boundary(&mut env, |env| {
        // SAFETY: Exclusive Java lease spans this inspection.
        let Handle::Producer(Some(writer)) = (unsafe { &*(pointer as *const Handle) }) else {
            return Err(Error::Closed("producer is closed"));
        };
        env.byte_array_from_slice(&writer.identity().to_bytes())
            .map(jni::objects::JPrimitiveArray::into_raw)
            .map_err(Error::sdk)
    })
}

/// Run a downcall's `work`, which returns 1 with a result in `output` and 0
/// without. A failure or panic returns a negative status and leaves in `output`
/// the message's length as `u32`, then up to 124 bytes of it.
fn fast(output: *mut [u64; 16], work: impl FnOnce() -> Result<i32, Error>) -> i32 {
    match catch_unwind(AssertUnwindSafe(work)) {
        Ok(Ok(value)) => value,
        result => {
            let error = match result {
                Ok(Err(error)) => error,
                _ => Error::sdk("native scalar operation panicked"),
            };
            let message = error.to_string();
            let mut count = message.len().min(124);
            while !message.is_char_boundary(count) {
                count -= 1;
            }
            // SAFETY: Each private scalar entry receives an aligned 128-byte output.
            // Copy into caller-owned storage: virtual threads may change OS threads.
            unsafe {
                output.cast::<u32>().write(count as u32);
                std::ptr::copy_nonoverlapping(message.as_ptr(), output.cast::<u8>().add(4), count);
            }
            values::failure(&error)
        }
    }
}
unsafe fn slice<'a>(pointer: *const u8, len: usize) -> &'a [u8] {
    if len == 0 {
        &[]
    } else {
        // SAFETY: Java's heap segment remains pinned for this critical downcall.
        unsafe { std::slice::from_raw_parts(pointer, len) }
    }
}
/// Clone one strong observer count for Rust; Java keeps its own.
///
/// # Safety
/// `pointer` came from `Arc::into_raw` and Java keeps it reachable.
unsafe fn pending_clone(pointer: i64) -> Arc<SharedTopicPendingRecord> {
    let pointer = pointer as *const SharedTopicPendingRecord;
    // SAFETY: Java's strong count keeps the allocation alive during this call.
    unsafe {
        Arc::increment_strong_count(pointer);
        Arc::from_raw(pointer)
    }
}

/// Generated or caller-selected identity; Java rejects a zero selected ID.
fn message_id(hi: u64, lo: u64, generate: i32) -> Result<ozzy::MessageId, Error> {
    if generate != 0 {
        return Ok(ozzy::MessageId::new());
    }
    input::message_id(hi, lo)
}

/// The open producer behind `pointer`.
///
/// # Safety
///
/// Java holds the producer's exclusive lease for this call.
unsafe fn producer<'a>(pointer: i64) -> Result<&'a mut SharedTopicWriter, Error> {
    // SAFETY: The caller holds the exclusive lease.
    match unsafe { &mut *(pointer as *mut Handle) } {
        Handle::Producer(Some(writer)) => Ok(writer),
        _ => Err(Error::Closed("producer is closed")),
    }
}
/// Probe admission once; a pending probe assigns nothing.
fn admit(
    writer: &mut SharedTopicWriter,
    record: RecordInput,
    key: &[u8],
    route: i32,
    output: *mut [u64; 16],
) -> Result<i32, Error> {
    let key = (route == -2).then_some(key);
    let partition = u32::try_from(route).ok();
    let route = crate::state::route(key, partition);
    match ozzy_bindings::probe(ozzy_bindings::send(writer, record, route)) {
        Poll::Pending => Ok(0),
        Poll::Ready(result) => {
            let pending = Arc::new(result?);
            let mut words = values::pending(&pending);
            words[4] = Arc::into_raw(pending) as u64;
            // SAFETY: Output is a live aligned 128-byte Java segment.
            unsafe {
                output.write(words);
            }
            Ok(1)
        }
    }
}
unsafe extern "C" fn try_send(
    pointer: i64,
    body: *const u8,
    len: usize,
    key: *const u8,
    key_len: usize,
    route: i32,
    hi: u64,
    lo: u64,
    generate: i32,
    due: i64,
    output: *mut [u64; 16],
) -> i32 {
    fast(output, || {
        // SAFETY: Both input segments are pinned for this critical downcall,
        // and Java holds the producer's exclusive lease.
        let (body, key, writer) =
            unsafe { (slice(body, len), slice(key, key_len), producer(pointer)?) };
        let record = writer.copy_record(message_id(hi, lo, generate)?, body);
        admit(writer, input::due(record, due), key, route, output)
    })
}
/// Multipart admission from one packed body and its part lengths.
unsafe extern "C" fn try_send_parts(
    pointer: i64,
    body: *const u8,
    len: usize,
    lengths: *const i32,
    count: usize,
    key: *const u8,
    key_len: usize,
    route: i32,
    hi: u64,
    lo: u64,
    generate: i32,
    due: i64,
    output: *mut [u64; 16],
) -> i32 {
    fast(output, || {
        // SAFETY: All three input segments are pinned for this critical downcall.
        let (body, key, lengths) = unsafe {
            (
                slice(body, len),
                slice(key, key_len),
                std::slice::from_raw_parts(lengths, count),
            )
        };
        if count == 0 {
            return Err(input::invalid("record needs at least one part"));
        }
        // One copy of the packed body; parts share it until admission packs it.
        let packed = bytes::Bytes::copy_from_slice(body);
        let mut offset = 0_usize;
        let mut parts = Vec::with_capacity(count);
        for &length in lengths {
            let end = usize::try_from(length)
                .ok()
                .and_then(|length| offset.checked_add(length))
                .filter(|&end| end <= packed.len())
                .ok_or_else(|| input::invalid("invalid multipart lengths"))?;
            parts.push(packed.slice(offset..end));
            offset = end;
        }
        if offset != packed.len() {
            return Err(input::invalid("invalid multipart lengths"));
        }
        drop(packed);
        let record = RecordInput::multipart(message_id(hi, lo, generate)?, parts);
        // SAFETY: Java holds the producer's exclusive lease.
        let writer = unsafe { producer(pointer)? };
        admit(writer, input::due(record, due), key, route, output)
    })
}
/// Drop Java's observer counts. Zero entries are skipped.
unsafe extern "C" fn release_pending(pointers: *const i64, count: usize) {
    if count == 0 {
        return;
    }
    // SAFETY: Java passes a pinned array of `count` pointers it owns exactly once.
    let pointers = unsafe { std::slice::from_raw_parts(pointers, count) };
    for &pointer in pointers {
        if pointer != 0 {
            // SAFETY: Each nonzero pointer came from `Arc::into_raw` once.
            drop(unsafe { Arc::from_raw(pointer as *const SharedTopicPendingRecord) });
        }
    }
}
unsafe extern "C" fn try_next(pointer: i64, output: *mut [u64; 16]) -> i32 {
    // SAFETY: The caller's contract is `receive`'s.
    unsafe {
        receive(
            pointer,
            output,
            |reader| reader.try_next().map_err(Error::from),
            ozzy_bindings::Group::try_next,
        )
    }
}
/// Wait on the calling thread for the next record, at most `timeout`
/// nanoseconds. The SDK wakes this thread directly, without a task on the
/// binding executor. 0 means the wait ended without a record; delivery
/// state stays as `try_next` leaves it.
unsafe extern "C" fn wait_next(pointer: i64, timeout: i64, output: *mut [u64; 16]) -> i32 {
    let timeout = Duration::from_nanos(u64::try_from(timeout).unwrap_or(0));
    // SAFETY: The caller's contract is `receive`'s.
    unsafe {
        receive(
            pointer,
            output,
            |reader| {
                // SDK timers in the read register with the executor's driver.
                let _runtime = crate::execution::enter()?;
                let record = park_until(reader.next(), timeout);
                record.transpose().map_err(Error::from)
            },
            |member| {
                let _runtime = crate::execution::enter()?;
                park_until(member.next(), timeout).transpose()
            },
        )
    }
}
/// Take the consumer's next record as `read` or `member` finds it, and write
/// its words to `output`: 1 with a record, 0 without.
///
/// # Safety
/// Java holds an exclusive lease on `pointer` until its payload copies
/// finish, and `output` is aligned and live.
unsafe fn receive(
    pointer: i64,
    output: *mut [u64; 16],
    read: impl FnOnce(&mut TopicReader) -> Result<Option<TopicRecord>, Error>,
    member: impl FnOnce(&mut ozzy_bindings::Group) -> Result<Option<TopicRecord>, Error>,
) -> i32 {
    fast(output, || {
        // SAFETY: The caller holds the exclusive lease.
        let (record, delivered) = match unsafe { &mut *(pointer as *mut Handle) } {
            Handle::Consumer(consumer) => {
                consumer.delivered.clear();
                (read(&mut consumer.reader)?, &mut consumer.delivered)
            }
            Handle::Group(group) => {
                group.delivered.clear();
                (member(&mut group.member)?, &mut group.delivered)
            }
            _ => return Err(Error::sdk("not a consumer")),
        };
        let Some(record) = record else {
            return Ok(0);
        };
        let words = delivered.hold(record);
        // SAFETY: Output is aligned and live; payloads remain owned by `delivered`.
        unsafe {
            output.write(words);
        }
        Ok(1)
    })
}

/// Poll `future` on this thread, parked between polls, until it is ready or
/// `timeout` passes. The clock is read only once the future has to wait, so a
/// buffered record costs no clock read.
fn park_until<F: Future>(future: F, timeout: Duration) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    let waker = ozzy_bindings::unpark();
    let mut cx = Context::from_waker(&waker);
    let mut deadline = None;
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return Some(output);
        }
        let now = Instant::now();
        let left = deadline
            .get_or_insert_with(|| now + timeout)
            .saturating_duration_since(now);
        if left.is_zero() {
            return None;
        }
        std::thread::park_timeout(left);
    }
}

/// Submit one processed group record by partition and offset.
unsafe extern "C" fn try_acknowledge(
    pointer: i64,
    partition: i32,
    offset: i64,
    output: *mut [u64; 16],
) -> i32 {
    fast(output, || {
        // SAFETY: Java holds the group consumer's exclusive lease for this call.
        let Handle::Group(group) = (unsafe { &mut *(pointer as *mut Handle) }) else {
            return Err(Error::sdk("not a group consumer"));
        };
        let partition = u32::try_from(partition).map_err(Error::sdk)?;
        group
            .member
            .acknowledge(partition, offset.cast_unsigned())?;
        Ok(1)
    })
}
unsafe extern "C" fn try_confirmed(pointer: i64, output: *mut [u64; 16]) -> i32 {
    fast(output, || {
        // SAFETY: Immutable pending observers are Sync; Java fences reachability.
        let pending = unsafe { &*(pointer as *const SharedTopicPendingRecord) };
        match pending.try_confirmed() {
            Some(result) => {
                let words = values::receipt(&result.map_err(Error::sdk)?);
                // SAFETY: Output belongs exclusively to this Java caller.
                unsafe {
                    output.write(words);
                }
                Ok(1)
            }
            None => Ok(0),
        }
    })
}
