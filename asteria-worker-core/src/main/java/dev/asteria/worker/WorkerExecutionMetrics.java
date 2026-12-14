package dev.asteria.worker;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;

/** Recent local Handler outcomes and business latency for one Worker runtime. */
final class WorkerExecutionMetrics {
    private static final int MAX_SAMPLES = 64;
    private static final long WINDOW_NANOS = Duration.ofSeconds(60).toNanos();
    private static final double SAMPLE_WEIGHT = 0.2;

    private final LongSupplier ticker;
    private final long[] completedAt = new long[MAX_SAMPLES];
    private final boolean[] failed = new boolean[MAX_SAMPLES];
    private int first;
    private int size;
    private int failures;
    private double ewmaMillis;

    WorkerExecutionMetrics() {
        this(System::nanoTime);
    }

    WorkerExecutionMetrics(LongSupplier ticker) {
        this.ticker = Objects.requireNonNull(ticker);
    }

    long nanoTime() {
        return ticker.getAsLong();
    }

    synchronized void record(boolean failure, long elapsedNanos) {
        long now = nanoTime();
        expire(now);
        double elapsedMillis = Math.max(0, elapsedNanos) / 1_000_000.0;
        ewmaMillis = size == 0 ? elapsedMillis
                : (1 - SAMPLE_WEIGHT) * ewmaMillis + SAMPLE_WEIGHT * elapsedMillis;
        if (size == MAX_SAMPLES) {
            removeFirst();
        }
        int next = (first + size) % MAX_SAMPLES;
        completedAt[next] = now;
        failed[next] = failure;
        size++;
        if (failure) {
            failures++;
        }
    }

    synchronized ObjectNode snapshot(long sequence) {
        expire(nanoTime());
        ObjectNode snapshot = JsonNodeFactory.instance.objectNode()
                .put("sequence", sequence)
                .put("sampleCount", size)
                .put("failureCount", failures);
        if (size > 0) {
            snapshot.put("ewmaLatencyMillis", ewmaMillis);
        }
        return snapshot;
    }

    private void expire(long now) {
        while (size > 0 && now - completedAt[first] >= WINDOW_NANOS) {
            removeFirst();
        }
        if (size == 0) {
            ewmaMillis = 0;
        }
    }

    private void removeFirst() {
        if (failed[first]) {
            failures--;
        }
        first = (first + 1) % MAX_SAMPLES;
        size--;
    }
}
