package io.ozzy;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Record delivery shared by topic and group consumers; both native handles answer op 5. */
final class Reads {
    static Iterator<Record> iterator(NativeResource resource) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return !resource.isClosed();
            }

            @Override
            public Record next() {
                if (!hasNext()) throw new NoSuchElementException();
                return Reads.next(resource);
            }
        };
    }

    static Record next(NativeResource resource) {
        Object result = submit(resource);
        if (result instanceof Record record) return record;
        @SuppressWarnings("unchecked")
        var future = (CompletableFuture<Record>) result;
        return NativeFuture.await(future);
    }

    static CompletableFuture<Record> nextAsync(NativeResource resource) {
        Object result = submit(resource);
        if (result instanceof Record record) return CompletableFuture.completedFuture(record);
        @SuppressWarnings("unchecked")
        var future = (CompletableFuture<Record>) result;
        return future;
    }

    private static Object submit(NativeResource resource) {
        resource.enter();
        try {
            Record record = Fast.next(resource);
            if (record != null) {
                resource.exit();
                return record;
            }
        } catch (Throwable error) {
            resource.exit();
            throw error;
        }
        return NativeFuture.leased(resource, 5, null, null, null, null, null, null, null);
    }

    static Optional<Record> tryNext(NativeResource resource) {
        resource.enter();
        try {
            return Optional.ofNullable(Fast.next(resource));
        } finally {
            resource.exit();
        }
    }

    private Reads() {}
}
