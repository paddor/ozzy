package io.ozzy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Finite per-client Rust SDK reservations. Transport compression is selected by endpoint scheme.
 *
 * @param brokers one broker or all three quorum brokers
 * @param limits outbound and independent inbound bounds
 * @param capacity client role and reader-queue reservations
 * @param batching producer batch target and pipelined APPENDs
 * @param requestTimeout positive request timeout
 * @param compression LZ4, Zstd, or raw APPEND payloads
 * @param ownerThreads Rust SDK threads (1 to 64); partition writers take them in turn, while reads
 *     and control stay on the first
 * @param keyFile this client's secret key file, which {@code ozzy keygen} creates, or null in a
 *     deployment without keys
 */
public record ClientConfig(
        List<BrokerAddress> brokers,
        Limits limits,
        Capacity capacity,
        Batching batching,
        Duration requestTimeout,
        Compression compression,
        int ownerThreads,
        Path keyFile) {
    /** Payload packing; consumers automatically decode every encoding. */
    public enum Compression {
        /** Adaptive whole-APPEND LZ4, falling back to raw when smaller. */
        LZ4,
        /** Uncompressed APPEND payloads. */
        RAW,
        /**
         * Whole-APPEND Zstd at the SDK's fixed level, falling back to raw when smaller.
         * Experimental: less tested than LZ4; packs large APPENDs about 12% smaller for more
         * producer and consumer CPU.
         */
        ZSTD
    }

    /**
     * Checked record/frame bounds. Sizes count uncompressed record bytes.
     *
     * @param packetBytes maximum envelope payload bytes
     * @param recordBytes maximum bytes in one record
     * @param records maximum producer batch records
     * @param parts maximum producer batch parts
     * @param readerRecords maximum records in an inbound frame
     * @param readerParts maximum parts in an inbound frame
     */
    public record Limits(
            int packetBytes,
            int recordBytes,
            int records,
            int parts,
            int readerRecords,
            int readerParts) {
        /** Use 1 MiB packets, 64 KiB records, 64/256 outbound and 2048/2048 inbound bounds. */
        public Limits() {
            this(1048576, 65536, 64, 256, 2048, 2048);
        }

        /** Reject zero or negative bounds before opening native state. */
        public Limits {
            if (packetBytes <= 0
                    || recordBytes <= 0
                    || records <= 0
                    || parts <= 0
                    || readerRecords <= 0
                    || readerParts <= 0)
                throw new IllegalArgumentException("limits must be positive");
        }
    }

    /**
     * Capacity shared across this client's handles.
     *
     * @param partitions maximum topic partitions, with those the topics may get later
     * @param producers reserved producer handles
     * @param consumers reserved consumer handles
     * @param readerQueueMessages OMQ receive window, 1 through 64
     */
    public record Capacity(int partitions, int producers, int consumers, int readerQueueMessages) {
        /** Reserve 16 partitions, one producer, one consumer, and a 32-frame queue. */
        public Capacity() {
            this(16, 1, 1, 32);
        }

        /** Validate positive roles and a bounded publication window. */
        public Capacity {
            if (partitions <= 0
                    || producers <= 0
                    || consumers <= 0
                    || readerQueueMessages < 1
                    || readerQueueMessages > 64)
                throw new IllegalArgumentException("invalid client capacity");
        }
    }

    /**
     * Producer batching per partition. A batch is full when it reaches the target or a {@link
     * Limits} bound, such as {@code records}. Full batches may go out while earlier APPENDs await
     * confirmation, up to {@code inflightAppends}. A partial batch waits for those confirmations,
     * so sparse sends add no timer delay. A positive {@code pendingBytes} bounds the admitted,
     * unconfirmed bytes of each producer across all its partitions: {@code send} waits for
     * confirmations beyond it, so a saturated client holds a short queue instead of a long one.
     *
     * @param targetBytes uncompressed APPEND payload target; a larger record goes alone
     * @param inflightAppends APPENDs awaiting confirmation per partition, 1 to 64
     * @param pendingBytes unconfirmed bytes per producer across partitions; 0 bounds each
     *     partition only
     */
    public record Batching(int targetBytes, int inflightAppends, long pendingBytes) {
        /** Use a 64 KiB target, one APPEND in flight, and per-partition bounds only. */
        public Batching() {
            this(65536, 1);
        }

        /**
         * Bound each partition only.
         *
         * @param targetBytes uncompressed APPEND payload target; a larger record goes alone
         * @param inflightAppends APPENDs awaiting confirmation per partition, 1 to 64
         */
        public Batching(int targetBytes, int inflightAppends) {
            this(targetBytes, inflightAppends, 0);
        }

        /** Reject zero or negative values before opening native state. */
        public Batching {
            if (targetBytes <= 0 || inflightAppends <= 0 || pendingBytes < 0)
                throw new IllegalArgumentException("batching must be positive");
        }
    }

    /**
     * Construct with default finite limits and adaptive LZ4.
     *
     * @param brokers one broker or all three quorum brokers
     */
    public ClientConfig(List<BrokerAddress> brokers) {
        this(
                brokers,
                new Limits(),
                new Capacity(),
                new Batching(),
                Duration.ofSeconds(5),
                Compression.LZ4);
    }

    /**
     * Construct with one SDK owner thread.
     *
     * @param brokers one broker or all three quorum brokers
     * @param limits outbound and independent inbound bounds
     * @param capacity client role and reader-queue reservations
     * @param batching producer batch target and pipelined APPENDs
     * @param requestTimeout positive request timeout
     * @param compression LZ4, Zstd, or raw APPEND payloads
     */
    public ClientConfig(
            List<BrokerAddress> brokers,
            Limits limits,
            Capacity capacity,
            Batching batching,
            Duration requestTimeout,
            Compression compression) {
        this(brokers, limits, capacity, batching, requestTimeout, compression, 1, null);
    }

    /** Snapshot addresses and validate local fields; Rust validates aggregate reservations. */
    public ClientConfig {
        brokers = List.copyOf(brokers);
        Objects.requireNonNull(limits);
        Objects.requireNonNull(capacity);
        Objects.requireNonNull(batching);
        Objects.requireNonNull(requestTimeout);
        Objects.requireNonNull(compression);
        if (brokers.size() != 1 && brokers.size() != 3)
            throw new IllegalArgumentException("supply one or three brokers");
        if (brokers.stream().map(BrokerAddress::nodeId).distinct().count() != brokers.size())
            throw new IllegalArgumentException("duplicate broker identity");
        if (requestTimeout.isNegative() || requestTimeout.isZero())
            throw new IllegalArgumentException("request timeout must be positive");
        if (ownerThreads < 1 || ownerThreads > 64)
            throw new IllegalArgumentException("owner threads must be 1 to 64");
        requestTimeout.toNanos();
    }

    /**
     * Return a copy selecting payload compression.
     *
     * @param value payload compression
     * @return the updated copy
     */
    public ClientConfig withCompression(Compression value) {
        return new ClientConfig(
                brokers, limits, capacity, batching, requestTimeout, value, ownerThreads, keyFile);
    }

    /**
     * Return a copy with new record/frame bounds.
     *
     * @param value record and frame bounds
     * @return the updated copy
     */
    public ClientConfig withLimits(Limits value) {
        return new ClientConfig(
                brokers, value, capacity, batching, requestTimeout, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with new role and queue capacity.
     *
     * @param value role and reader-queue capacity
     * @return the updated copy
     */
    public ClientConfig withCapacity(Capacity value) {
        return new ClientConfig(
                brokers, limits, value, batching, requestTimeout, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with new producer batching.
     *
     * @param value batch target and pipelined APPENDs
     * @return the updated copy
     */
    public ClientConfig withBatching(Batching value) {
        return new ClientConfig(
                brokers, limits, capacity, value, requestTimeout, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with a positive request timeout.
     *
     * @param value positive request timeout
     * @return the updated copy
     */
    public ClientConfig withRequestTimeout(Duration value) {
        return new ClientConfig(
                brokers, limits, capacity, batching, value, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with a number of Rust SDK owner threads. Partition writers take them in turn,
     * so one client's producers spread over several cores.
     *
     * @param value SDK owner threads, 1 to 64
     * @return the updated copy
     */
    public ClientConfig withOwnerThreads(int value) {
        return new ClientConfig(brokers, limits, capacity, batching, requestTimeout, compression, value, keyFile);
    }

    /**
     * Return a copy that proves a key. Every broker then needs its public key.
     *
     * @param value secret key file, or null for a deployment without keys
     * @return the updated copy
     */
    public ClientConfig withKeyFile(Path value) {
        return new ClientConfig(
                brokers,
                limits,
                capacity,
                batching,
                requestTimeout,
                compression,
                ownerThreads,
                value);
    }

    long[] settings() {
        return new long[] {
            limits.packetBytes,
            limits.recordBytes,
            limits.records,
            limits.parts,
            limits.readerRecords,
            limits.readerParts,
            capacity.partitions,
            capacity.producers,
            capacity.consumers,
            capacity.readerQueueMessages,
            batching.targetBytes,
            batching.inflightAppends,
            requestTimeout.toNanos(),
            switch (compression) {
                case RAW -> 0;
                case LZ4 -> 1;
                case ZSTD -> 2;
            },
            ownerThreads,
            batching.pendingBytes
        };
    }
}
