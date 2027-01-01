package io.ozzy;

import java.util.Objects;
import java.util.UUID;

/**
 * One broker to connect to: its identity and its two endpoints. All three come from the deployment:
 * the ID from its identity file, the endpoints from the broker's {@code peer} and {@code
 * data_peer}. The endpoint's scheme selects transport compression, for example {@code tcp://} or
 * {@code lz4+tcp://}.
 *
 * @param nodeId UUID from the broker identity file
 * @param peer control endpoint: lookups, subscriptions, and confirmations
 * @param dataPeer endpoint for records that are sent or replayed; not the same as {@code peer}
 * @param publicKey key the broker has to prove, or null in a deployment without keys. Either every
 *     broker has one and the client a {@linkplain ClientConfig#keyFile() key file}, or neither
 */
public record BrokerAddress(UUID nodeId, String peer, String dataPeer, String publicKey) {
    /**
     * A broker of a deployment without keys.
     *
     * @param nodeId UUID from the broker identity file
     * @param peer control endpoint: lookups, subscriptions, and confirmations
     * @param dataPeer endpoint for records that are sent or replayed
     */
    public BrokerAddress(UUID nodeId, String peer, String dataPeer) {
        this(nodeId, peer, dataPeer, null);
    }

    /**
     * Check what needs no native code. Endpoints and the key are parsed when a client connects.
     *
     * @throws IllegalArgumentException if the identity is zero
     */
    public BrokerAddress {
        Objects.requireNonNull(nodeId);
        Objects.requireNonNull(peer);
        Objects.requireNonNull(dataPeer);
        if (nodeId.getMostSignificantBits() == 0 && nodeId.getLeastSignificantBits() == 0)
            throw new IllegalArgumentException("broker identity must be nonzero");
    }
}
