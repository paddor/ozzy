package io.ozzy;

/**
 * Another operation on the same handle has not finished yet. Nothing was done; the handle is free
 * once that operation completes, times out, or is canceled. Send from one thread per producer, or
 * give each thread a producer of its own.
 */
public final class BusyException extends OzzyException {
    /** Construct a busy-handle error. */
    public BusyException() {
        super("operation already in progress");
    }

    private static final long serialVersionUID = 1L;
}
