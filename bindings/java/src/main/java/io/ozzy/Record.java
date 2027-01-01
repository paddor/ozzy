package io.ozzy;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/**
 * One record from a {@link Consumer} or {@link GroupConsumer}. Partition and offset together say
 * where it is in the topic. Its payload is a copy on the Java heap, so it stays valid after the
 * next receive and after the consumer is closed.
 */
public final class Record {
    private final long[] metadata;
    private final byte[][] payload;

    Record(long[] metadata, byte[][] payload) {
        this.metadata = metadata;
        this.payload = payload;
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
     * @return the partition number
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
     * Position of the record in its partition, counted from zero over all producers.
     *
     * @return the offset as unsigned long bits
     */
    public long offset() {
        return metadata[5];
    }

    /**
     * Message ID the producer gave the record, or the SDK generated. The same event sent twice has
     * one ID, so it can serve to recognize a repeat.
     *
     * @return the message ID
     */
    public UUID messageId() {
        return new UUID(metadata[6], metadata[7]);
    }

    /**
     * The record's parts, as they were sent. Every call returns new buffers with positions of their
     * own, over the same bytes.
     *
     * @return one read-only buffer per part, in order
     */
    public List<ByteBuffer> parts() {
        return Arrays.stream(payload).map(p -> ByteBuffer.wrap(p).asReadOnlyBuffer()).toList();
    }

    /**
     * The payload of a record with a single part, which is what {@link Producer#send(byte[])}
     * makes.
     *
     * @return a read-only buffer of the only part
     * @throws IllegalStateException if the record has several parts; use {@link #parts()}
     */
    public ByteBuffer body() {
        if (payload.length != 1) throw new IllegalStateException("record is multipart");
        return ByteBuffer.wrap(payload[0]).asReadOnlyBuffer();
    }
}
