package io.ozzy;

/**
 * The Rust SDK or a broker failed an operation; the message says why. {@link ClosedException} and
 * {@link BusyException} are the cases a program can tell apart by type. An invalid argument is an
 * {@link IllegalArgumentException} instead.
 *
 * <p>A failed confirmation, flush, or close of a producer leaves the outcome of its unconfirmed
 * records unknown: they may be stored. Sending such a record again can store it twice, unless it
 * has the same {@linkplain SendOptions#withId message ID} and the topic deduplicates.
 *
 * <p>When an interrupt ended a blocking call, the cause is an {@link InterruptedException}.
 */
public class OzzyException extends RuntimeException {
    /**
     * Construct a failure with its native diagnostic.
     *
     * @param message native diagnostic text
     */
    public OzzyException(String message) {
        super(message);
    }

    /**
     * Construct a failure with its cause.
     *
     * @param message diagnostic text
     * @param cause underlying failure
     */
    public OzzyException(String message, Throwable cause) {
        super(message, cause);
    }

    private static final long serialVersionUID = 1L;
}
