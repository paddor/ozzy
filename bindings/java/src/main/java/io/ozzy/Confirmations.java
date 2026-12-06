package io.ozzy;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.PriorityQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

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
        private static final Comparator<Waiter> ORDER =
                (a, b) -> Long.compareUnsigned(a.record.sequence(), b.record.sequence());
        private final PriorityQueue<Waiter> waiters = new PriorityQueue<>(ORDER);
        // Set while one thread sweeps or one native wait is outstanding.
        private boolean armed;

        CompletableFuture<Receipt> add(PendingRecord record) {
            var waiter = new Waiter(record);
            boolean sweep;
            synchronized (this) {
                waiters.add(waiter);
                sweep = !armed;
                armed = true;
            }
            if (sweep) sweep(null, null);
            return waiter.future;
        }

        // Complete settled observers in sequence order, then wait on the lowest pending one.
        // A wait that failed without settling its record fails that observer, so a broken
        // executor cannot loop here.
        private void sweep(Waiter waited, Throwable failure) {
            for (; ; ) {
                var ready = new ArrayList<Waiter>();
                Waiter pending = null;
                synchronized (this) {
                    for (Waiter head; (head = waiters.peek()) != null; ready.add(waiters.poll())) {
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
                for (Waiter waiter : ready) waiter.finish();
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
