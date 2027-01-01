package io.ozzy;

import java.util.UUID;

/**
 * Proof that a record is stored, and where. It says nothing about consumers: they may get the
 * record later, or more than once after a restart.
 */
public final class Receipt {
    /** Which copies of the record were durable when it was confirmed. */
    public enum Policy {
        /** That of the only broker. There is no failover if its disk is lost. */
        LOCAL_DURABLE,
        /** Those of two of the three brokers, so the record survives the loss of one. */
        QUORUM_DURABLE
    }

    /** What the brokers did with the record. */
    public enum Disposition {
        /** Stored as a new record. */
        STORED,
        /**
         * Not stored again: the partition has a record with the same message ID, whose offset this
         * is. Only on topics with deduplication, and within its window.
         */
        DUPLICATE,
        /**
         * Stored, but held back from consumers until its due time. The offset is a schedule
         * sequence; the record gets its real offset when it is released.
         */
        SCHEDULED
    }

    private final long[] metadata;

    Receipt(long[] metadata) {
        this.metadata = metadata;
    }

    /**
     * ID of the topic, which a topic created again under the same name does not share.
     *
     * @return the topic UUID
     */
    public UUID topicId() {
        return new UUID(metadata[0], metadata[1]);
    }

    /**
     * Partition the record is stored in.
     *
     * @return the destination partition
     */
    public int partition() {
        return (int) metadata[2];
    }

    /**
     * ID of this creation of the partition.
     *
     * @return the partition incarnation UUID
     */
    public UUID incarnation() {
        return new UUID(metadata[3], metadata[4]);
    }

    /**
     * Position of the record in its partition, the same as {@link Record#offset()} of a consumer.
     * For a {@link Disposition#SCHEDULED} record it is the schedule sequence instead.
     *
     * @return the offset or schedule sequence as unsigned long bits
     */
    public long offset() {
        return metadata[5];
    }

    /**
     * Message ID of the record: the one sent with it, or the one the SDK generated.
     *
     * @return the event UUID
     */
    public UUID messageId() {
        return new UUID(metadata[6], metadata[7]);
    }

    /**
     * ID of the producer that sent the record.
     *
     * @return the producer UUID
     */
    public UUID producerId() {
        return new UUID(metadata[8], metadata[9]);
    }

    /**
     * Generation of the producer on this partition. A takeover advances it.
     *
     * @return the producer epoch as unsigned long bits
     */
    public long producerEpoch() {
        return metadata[10];
    }

    /**
     * Ownership fence of the partition that the record was sent under. It does not change with the
     * partition's leader.
     *
     * @return the owner epoch as unsigned long bits
     */
    public long ownerEpoch() {
        return metadata[11];
    }

    /**
     * The record's {@link PendingRecord#sequence()}.
     *
     * @return the retry sequence as unsigned long bits
     */
    public long sequence() {
        return metadata[12];
    }

    /**
     * What the brokers did with the record.
     *
     * @return {@link Disposition#STORED}, {@link Disposition#DUPLICATE}, or {@link
     *     Disposition#SCHEDULED}
     */
    public Disposition disposition() {
        return Disposition.values()[(int) metadata[13]];
    }

    /**
     * Which copies were durable when the record was confirmed.
     *
     * @return the durability policy that confirmed the record
     */
    public Policy policy() {
        return metadata[14] == 1 ? Policy.LOCAL_DURABLE : Policy.QUORUM_DURABLE;
    }
}
