package dev.asteria.remote;

import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.ProtocolMessage;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/**
 * Pending requests for exactly one connection. Removal and asynchronous completion
 * submission are linearized with close; user continuations never execute on this lock's owner.
 */
public final class PendingRequestRegistry implements AutoCloseable {
    private final Map<Long, Entry> entries = new HashMap<>();
    private final ScheduledExecutorService deadlines;
    private final Executor completions;
    private boolean closed;

    PendingRequestRegistry(ScheduledExecutorService deadlines, Executor completions) {
        this.deadlines = deadlines;
        this.completions = completions;
    }

    synchronized CompletableFuture<ProtocolMessage> register(long id, MessageType expected, Duration timeout) {
        if (closed) {
            throw new IllegalStateException("Connection is closed");
        }
        if (id <= 0 || timeout.isNegative() || timeout.isZero() || entries.containsKey(id)) {
            throw new IllegalArgumentException("Invalid pending request");
        }
        long delay = timeout.toNanos();
        Entry entry = new Entry(expected);
        entries.put(id, entry);
        try {
            entry.timeout = deadlines.schedule(() -> fail(id, new TimeoutException("RPC request timed out")),
                    delay, TimeUnit.NANOSECONDS);
        } catch (RuntimeException exception) {
            entries.remove(id);
            throw exception;
        }
        entry.future.whenComplete((result, failure) -> discard(id, entry));
        return entry.future;
    }

    private synchronized void discard(long id, Entry entry) {
        if (entries.remove(id, entry)) {
            entry.timeout.cancel(false);
        }
    }

    private synchronized Entry remove(long id) {
        Entry entry = entries.remove(id);
        if (entry != null) {
            entry.timeout.cancel(false);
        }
        return entry;
    }

    synchronized void receive(ProtocolMessage response) {
        Entry entry = remove(response.getRequestId());
        if (entry == null) {
            return;
        }
        if (response.getType() != entry.expected) {
            deliver(entry, null, new IllegalArgumentException("Unexpected RPC response type"));
            throw new IllegalArgumentException("Unexpected RPC response type");
        }
        deliver(entry, response, null);
    }

    synchronized void fail(long id, Throwable failure) {
        Entry entry = remove(id);
        if (entry != null) {
            deliver(entry, null, failure);
        }
    }

    private void deliver(Entry entry, ProtocolMessage response, Throwable failure) {
        completions.execute(() -> {
            if (failure == null) {
                entry.future.complete(response);
            } else {
                entry.future.completeExceptionally(failure);
            }
        });
    }

    public synchronized int size() {
        return entries.size();
    }

    @Override
    public synchronized void close() {
        closed = true;
        List<Entry> remaining = new ArrayList<>(entries.values());
        entries.clear();
        remaining.forEach(entry -> entry.timeout.cancel(false));
        remaining.forEach(entry -> deliver(entry, null, new ClosedChannelException()));
    }

    private static final class Entry {
        private final MessageType expected;
        private final CompletableFuture<ProtocolMessage> future = new CompletableFuture<>();
        private ScheduledFuture<?> timeout;

        private Entry(MessageType expected) {
            this.expected = expected;
        }
    }
}
