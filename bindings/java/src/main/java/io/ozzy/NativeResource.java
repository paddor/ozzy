package io.ozzy;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.ref.Cleaner;
import java.lang.ref.Reference;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Owns one native handle and leases it to one operation at a time. Every native call on the handle
 * runs between {@link #enter()} and {@link #exit()}, or holds the lease in a {@link NativeFuture}.
 */
final class NativeResource {
    private static final Cleaner CLEANER = Cleaner.create();
    // Holds the pointer, apart from this object so that the cleaner can release it.
    private final State state;
    private final Cleaner.Cleanable cleanup;
    // The lease.
    private final AtomicBoolean busy = new AtomicBoolean();
    // Set when a close starts and never reset: after a canceled close, only another one may run.
    private volatile boolean sealed;
    private volatile NativeFuture<Void> closing;
    // The group that takes the next pending records; a producer's, and used under its lease.
    private PendingHandles pending;
    private Confirmations confirmations;
    // Where the calls in Fast write their 16 result words, or an error. Used under the lease.
    final MemorySegment scratch;

    NativeResource(long pointer) {
        // An automatic arena frees with this handle; closing a shared arena would
        // handshake every JVM thread, here often on the binding executor.
        scratch = Arena.ofAuto().allocate(128, 8);
        state = new State();
        cleanup = CLEANER.register(this, state);
        // Nothing that can allocate or throw follows native ownership transfer.
        state.pointer.set(pointer);
    }

    PendingHandles observe(long pointer) {
        if (pending == null || pending.full()) pending = new PendingHandles();
        pending.add(pointer);
        return pending;
    }

    // Created under the producer lease that admits a record; records keep it past close.
    Confirmations confirmations() {
        if (confirmations == null) confirmations = new Confirmations();
        return confirmations;
    }

    long pointer() {
        return state.pointer.get();
    }

    long enter() {
        return enter(false);
    }

    private long enter(boolean closingOperation) {
        if (pointer() == 0 || (sealed && !closingOperation)) throw new ClosedException();
        if (!busy.compareAndSet(false, true)) throw new BusyException();
        if (pointer() == 0 || (sealed && !closingOperation)) {
            exit();
            throw new ClosedException();
        }
        return pointer();
    }

    void exit() {
        busy.set(false);
        Reference.reachabilityFence(this);
    }

    boolean isClosed() {
        return pointer() == 0;
    }

    CompletableFuture<Void> closeAsync(Consumer consumer) {
        if (isClosed()) return CompletableFuture.completedFuture(null);
        NativeFuture<Void> previous = closing;
        if (previous != null && !previous.isCancelled() && !previous.isCompletedExceptionally())
            return previous;
        long pointer = enter(true);
        sealed = true;
        NativeFuture<Void> future;
        try {
            future = new NativeFuture<>(this, null, true, consumer);
        } catch (Throwable error) {
            exit();
            throw error;
        }
        closing = future;
        future.start(pointer, 7, null, null, null, null, null, null);
        return future;
    }

    // Called only after Rust has restored the Box, while this lease is still held.
    void disposeLeased() {
        pending = null;
        cleanup.clean();
    }

    void discard() {
        if (isClosed()) return;
        enter(true);
        try {
            disposeLeased();
        } finally {
            exit();
        }
    }

    private static final class State implements Runnable {
        final AtomicLong pointer = new AtomicLong();

        @Override
        public void run() {
            long value = pointer.getAndSet(0);
            if (value != 0) Native.release(value);
        }
    }
}
