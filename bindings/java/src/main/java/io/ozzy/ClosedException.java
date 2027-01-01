package io.ozzy;

/**
 * The handle is closed, or its close has begun. If only its client was closed, its operations fail
 * with a plain {@link OzzyException} instead.
 */
public final class ClosedException extends OzzyException {
    /** Construct a closed-handle error. */
    public ClosedException() {
        super("handle is closed");
    }

    ClosedException(String message) {
        super(message);
    }

    private static final long serialVersionUID = 1L;
}
