package io.ozzy;

import java.lang.ref.Reference;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * A record that was sent, and the way to learn that it is stored. The SDK sends it whether anyone
 * asks or not: dropping this object, or canceling a wait, withdraws nothing. It may be used from
 * any thread, by several at once, and after its producer is closed.
 */
public final class PendingRecord {
    private final long topicHi, topicLo, sequence;
    private final int partition;
    private final long pointer;
    private final PendingHandles lifetime;
    private final Confirmations confirmations;

    PendingRecord(
            NativeResource owner,
            long pointer,
            long topicHi,
            long topicLo,
            int partition,
            long sequence) {
        this.topicHi = topicHi;
        this.topicLo = topicLo;
        this.partition = partition;
        this.sequence = sequence;
        this.pointer = pointer;
        confirmations = owner.confirmations();
        // Ownership moves to the cleaner last: a failure before it leaves the release to
        // the caller, and none may follow it.
        lifetime = owner.observe(pointer);
    }

    /**
     * ID of the topic, which a topic created again under the same name does not share.
     *
     * @return the topic UUID
     */
    public UUID topicId() {
        return new UUID(topicHi, topicLo);
    }

    /**
     * Partition the record goes to. It does not change on retries.
     *
     * @return the destination partition
     */
    public int partition() {
        return partition;
    }

    /**
     * Number by which the brokers recognize a retry of this record. It counts per producer and
     * partition, and is not the record's offset: that comes with the receipt.
     *
     * @return the retry sequence as unsigned long bits
     */
    public long sequence() {
        return sequence;
    }

    /**
     * Ask for the receipt without waiting.
     *
     * @return the receipt, or empty while the record is not confirmed yet
     * @throws OzzyException if the record failed for good; its outcome is unknown
     */
    public Optional<Receipt> tryConfirmed() {
        try {
            return Optional.ofNullable(Fast.confirmed(pointer));
        } finally {
            Reference.reachabilityFence(lifetime);
        }
    }

    /**
     * Wait until the record is stored durably: by the only broker, or by two of three. The SDK
     * retries through broken connections and leader changes for as long as it takes, so this waits
     * without a limit while the brokers are away.
     *
     * <p>Waiting for each record before sending the next makes a batch of every record. Send
     * several first, and then wait for them.
     *
     * @return the durable confirmation
     * @throws OzzyException if the record failed for good, or the wait was interrupted. It may be
     *     stored nevertheless
     */
    public Receipt confirmed() {
        Receipt ready = tryConfirmed().orElse(null);
        return ready != null ? ready : NativeFuture.await(waiting());
    }

    /**
     * {@link #confirmed()} without blocking. Canceling the future, also by {@code orTimeout}, stops
     * only this wait. A failure, even one known already, completes the future exceptionally.
     * Observers of one producer partition share a single native wait, so waiting on every record
     * stays cheap.
     *
     * @return a future that completes with the durable confirmation
     */
    public CompletableFuture<Receipt> confirmedAsync() {
        Receipt ready;
        try {
            ready = tryConfirmed().orElse(null);
        } catch (OzzyException error) {
            return CompletableFuture.failedFuture(error);
        }
        return ready != null
                ? CompletableFuture.completedFuture(ready)
                : confirmations.observe(this);
    }

    /** One native wait for this record, which completes on its own native task. */
    CompletableFuture<Receipt> waiting() {
        var future = new NativeFuture<Receipt>(null, null, false, null);
        try {
            future.start(pointer, 6, null, null, null, null, null, null);
        } finally {
            Reference.reachabilityFence(lifetime);
        }
        return future;
    }
}
