package io.ozzy;

import java.util.Objects;
import java.util.UUID;

/**
 * Where a record goes, and optionally its message ID and due time. Immutable, so one value may
 * serve many records, except that a message ID belongs to one.
 */
public final class SendOptions {
    /**
     * Let the SDK pick the partition and generate a UUIDv7 message ID. It stays on one partition
     * for about a batch before it moves on, so consecutive records may land on different
     * partitions, in no order between them.
     */
    public static final SendOptions AUTOMATIC = new SendOptions(null, null, null);

    /** No due time: the record is stored at once. */
    private static final long IMMEDIATE = -1;

    final byte[] key;
    final Integer partition;
    final UUID id;
    final long due;

    /**
     * Options without a due time. With neither key nor partition, the SDK picks the partition.
     *
     * @param key {@linkplain #key(byte[]) routing key}, copied; or null
     * @param partition exact numeric partition, or null
     * @param id {@linkplain #withId nonzero message ID}, or null for a generated UUIDv7
     * @throws IllegalArgumentException if both key and partition are given, the partition is
     *     negative, or the ID is zero
     */
    public SendOptions(byte[] key, Integer partition, UUID id) {
        this(key, partition, id, IMMEDIATE);
    }

    private SendOptions(byte[] key, Integer partition, UUID id, long due) {
        if (key != null && partition != null)
            throw new IllegalArgumentException("key and partition are exclusive");
        if (partition != null && partition < 0)
            throw new IllegalArgumentException("negative partition");
        if (id != null && id.getMostSignificantBits() == 0 && id.getLeastSignificantBits() == 0)
            throw new IllegalArgumentException("message ID must be nonzero");
        this.key = key == null ? null : key.clone();
        this.partition = partition;
        this.id = id;
        this.due = due;
    }

    /**
     * Send to one partition. Partitions count from 0 to {@link Producer#partitionCount()} - 1; the
     * send fails if there is none with this number.
     *
     * @param partition partition number, not negative
     * @return options routing to that partition
     */
    public static SendOptions partition(int partition) {
        return new SendOptions(null, partition, null);
    }

    /**
     * Send to the partition that a key's hash selects, so that records with the same key keep their
     * order. The key is not stored with the record. When the topic gets more partitions, a key may
     * lead to another one.
     *
     * @param key routing key, copied
     * @return options routing by that key
     */
    public static SendOptions key(byte[] key) {
        return new SendOptions(Objects.requireNonNull(key), null, null);
    }

    /**
     * Return a copy with a message ID of your own, one per event. Give the same ID when you send an
     * event again after an unknown outcome: a topic with deduplication then stores it once, if the
     * copies come within its window and go to the same partition. Other topics store both.
     *
     * @param id nonzero message ID
     * @return the updated copy
     * @throws IllegalArgumentException if the ID is zero
     */
    public SendOptions withId(UUID id) {
        return new SendOptions(key, partition, Objects.requireNonNull(id), due);
    }

    /**
     * Return a copy that holds the record back from consumers until a point in time. Its receipt
     * then reports {@link Receipt.Disposition#SCHEDULED}. The send fails if the topic has no delay
     * configured, or the time is past its maximum delay. A time already past releases at once.
     *
     * @param dueMillis absolute Unix time in milliseconds, not negative; compared with the broker's
     *     clock
     * @return the updated copy
     * @throws IllegalArgumentException if the time is negative
     */
    public SendOptions withDueMillis(long dueMillis) {
        if (dueMillis < 0) throw new IllegalArgumentException("negative due time");
        return new SendOptions(key, partition, id, dueMillis);
    }

    int route() {
        return partition != null ? partition : key != null ? -2 : -1;
    }
}
