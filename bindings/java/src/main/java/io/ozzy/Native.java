package io.ozzy;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;

/**
 * The JNI calls, which start operations and inspect handles, and the library's loading. {@link
 * Fast} has the calls of the hot paths.
 */
final class Native {
    static {
        if (!Boolean.getBoolean("ozzy.native.registered")) load();
    }

    private static void load() {
        String path = System.getProperty("ozzy.native.path");
        if (path != null) {
            System.load(Path.of(path).toAbsolutePath().toString());
            return;
        }
        String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        if (!os.contains("linux"))
            throw new UnsupportedOperationException("Ozzy Java requires Linux");
        String arch = System.getProperty("os.arch");
        String platform =
                "linux-"
                        + (arch.equals("amd64")
                                ? "x86_64"
                                : arch.equals("arm64") ? "aarch64" : arch);
        String name = System.mapLibraryName("ozzy_java");
        try (InputStream resource =
                Native.class.getResourceAsStream("/io/ozzy/native/" + platform + "/" + name)) {
            if (resource == null) {
                System.loadLibrary("ozzy_java");
                return;
            }
            Path extracted = Files.createTempFile("ozzy-java-", "-" + name);
            try {
                Files.copy(resource, extracted, StandardCopyOption.REPLACE_EXISTING);
                System.load(extracted.toAbsolutePath().toString());
            } finally {
                // Linux keeps the mapping alive. Unlink now so abrupt exit leaves no file.
                Files.deleteIfExists(extracted);
            }
        } catch (IOException error) {
            throw new ExceptionInInitializerError(error);
        }
    }

    static native long open(
            NativeFuture<?> future,
            String[] addresses,
            long[] ids,
            long[] settings,
            String keyFile);

    /**
     * Start an operation and return its abort token, or 0 if it ended within the call. Operations:
     * 1 opens a producer, 2 a consumer, 3 sends, 4 flushes, 5 receives, 6 waits for a confirmation,
     * and 7 closes. 3, 5, and 7 keep the handle until the future's release. The handle is a pending
     * record for 6, and the client for the opens. Arguments an operation does not use are null.
     */
    static native long start(
            long handle,
            int operation,
            NativeFuture<?> future,
            String topic,
            long[] options,
            byte[][] parts,
            byte[] key,
            long[] id,
            byte[] identity);

    static native long group(
            long client, NativeFuture<?> future, String topic, String group, long[] options);

    /** Abort an operation if it still runs, and free its token, which is used up by this. */
    static native void cancel(long token);

    /** Drop a client, producer, or consumer without waiting for anything. */
    static native void release(long handle);

    /** Addresses of the functions that {@link Fast} calls, in the order it expects. */
    static native long[] addresses();

    /**
     * Read a handle's state. Kinds: 0 a producer's partition count, 1 a consumer's checkpoint as
     * topic ID and pairs of partition and offset, 2 its counters, 3 a group consumer's partitions.
     */
    static native long[] inspect(long handle, int kind);

    static native byte[] identity(long handle);

    /** The Java value of a native result. It owns the handle, which is released if this throws. */
    static Object wrap(
            int kind,
            long handle,
            long[] metadata,
            byte[][] payload,
            ClientConfig config,
            NativeResource owner) {
        try {
            return switch (kind) {
                case 0 -> null;
                case 1 -> new Client(handle, config);
                case 2 -> new Producer(handle, config);
                case 3 -> new Consumer(handle);
                case 4 ->
                        new PendingRecord(
                                owner,
                                handle,
                                metadata[0],
                                metadata[1],
                                (int) metadata[2],
                                metadata[3]);
                case 5 -> new Receipt(metadata);
                case 6 -> new Record(metadata, payload);
                case 7 -> new GroupConsumer(handle);
                default -> throw new OzzyException("invalid native result");
            };
        } catch (Throwable error) {
            if (handle != 0 && kind == 4) Fast.releasePending(handle);
            else if (handle != 0) release(handle);
            throw error;
        }
    }

    /** The error for a native failure's kind: -2 closed, -3 a refused argument. */
    static RuntimeException failure(int kind, String message) {
        return switch (kind) {
            case -2 -> new ClosedException(message);
            case -3 -> new IllegalArgumentException(message);
            default -> new OzzyException(message);
        };
    }

    /** Release a handle that was opened for a future which ended without it. */
    static void discard(Object value) {
        if (value instanceof Client c) c.resource.discard();
        else if (value instanceof Producer p) p.resource.discard();
        else if (value instanceof Consumer c) c.resource.discard();
        else if (value instanceof GroupConsumer g) g.resource.discard();
    }

    private Native() {}
}
