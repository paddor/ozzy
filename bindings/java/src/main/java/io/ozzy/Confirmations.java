package io.ozzy;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinTask;

// Asynchronous confirmation observers of one producer. A partition confirms its records as a
// sequence prefix, so each partition keeps one native wait, on its lowest pending observed record.
// When that wait ends, every confirmed observer completes through the nonblocking check. One
// native task then covers a whole APPEND instead of each record.
final class Confirmations {
    private final ConcurrentHashMap<Integer, Lane> lanes = new ConcurrentHashMap<>();

    CompletableFuture<Receipt> observe(PendingRecord record) {
        return lanes.computeIfAbsent(record.partition(), ignored -> new Lane()).add(record);
    }

    private static final class Lane {
        // Observers in sequence order. Records are usually observed in admission order, so a
        // waiter joins at the tail in constant time.
        private final ArrayDeque<Waiter> waiters = new ArrayDeque<>();
        // Set while one thread sweeps or one native wait is outstanding. That one also takes care
        // of observers added meanwhile.
        private boolean armed;

        CompletableFuture<Receipt> add(PendingRecord record) {
            var waiter = new Waiter(record);
            boolean sweep;
            synchronized (this) {
                insert(waiter);
                sweep = !armed;
                armed = true;
            }
            if (sweep) sweep(null, null);
            return waiter.future;
        }

        // An observer added out of sequence order moves before every later waiter.
        private void insert(Waiter waiter) {
            long sequence = waiter.record.sequence();
            Waiter last = waiters.peekLast();
            if (last == null || Long.compareUnsigned(last.record.sequence(), sequence) <= 0) {
                waiters.addLast(waiter);
                return;
            }
            var later = new ArrayDeque<Waiter>();
            while ((last = waiters.peekLast()) != null
                    && Long.compareUnsigned(last.record.sequence(), sequence) > 0) {
                later.push(waiters.pollLast());
            }
            waiters.addLast(waiter);
            while (!later.isEmpty()) waiters.addLast(later.pop());
        }

        // Wait on the lowest pending observer, then complete the settled ones in sequence order.
        // Waiting first keeps a continuation that blocks from stalling later confirmations.
        // A wait that failed without settling its record fails that observer, so a broken
        // executor cannot loop here.
        private void sweep(Waiter waited, Throwable failure) {
            var ready = new ArrayList<Waiter>();
            try {
                for (; ; ) {
                    Waiter pending = null;
                    synchronized (this) {
                        for (Waiter head;
                                (head = waiters.peek()) != null;
                                ready.add(waiters.poll())) {
                            if (head.settle()) continue;
                            if (head == waited && failure != null) {
                                head.error = failure;
                                continue;
                            }
                            pending = head;
                            break;
                        }
                        if (pending == null) armed = false;
                    }
                    if (pending == null) return;
                    CompletableFuture<Receipt> wait;
                    try {
                        wait = pending.record.waiting();
                    } catch (Throwable error) {
                        waited = pending;
                        failure = error;
                        continue;
                    }
                    // A wait that ended during start loops here instead of recursing.
                    if (wait.isDone()) {
                        waited = pending;
                        failure = wait.isCompletedExceptionally() ? wait.exceptionNow() : null;
                        continue;
                    }
                    Waiter next = pending;
                    wait.whenComplete((receipt, error) -> sweep(next, error));
                    return;
                }
            } finally {
                finish(ready);
            }
        }
    }

    // Continuations run on the completion pool, never on a thread that observed a record and
    // happened to sweep for others.
    private static void finish(ArrayList<Waiter> ready) {
        if (ready.isEmpty()) return;
        if (ForkJoinTask.getPool() == NativeFuture.COMPLETIONS) {
            for (Waiter waiter : ready) waiter.finish();
        } else {
            NativeFuture.COMPLETIONS.execute(
                    () -> {
                        for (Waiter waiter : ready) waiter.finish();
                    });
        }
    }

    private static final class Waiter {
        final PendingRecord record;
        final CompletableFuture<Receipt> future = new CompletableFuture<>();
        Receipt receipt;
        Throwable error;

        Waiter(PendingRecord record) {
            this.record = record;
        }

        boolean settle() {
            try {
                receipt = record.tryConfirmed().orElse(null);
                return receipt != null;
            } catch (OzzyException failed) {
                error = failed;
                return true;
            }
        }

        void finish() {
            if (error == null) future.complete(receipt);
            else future.completeExceptionally(error);
        }
    }
}
