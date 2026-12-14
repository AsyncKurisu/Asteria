package dev.asteria.worker;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionMetricsTest {
    @Test
    void ewmaUsesFirstDurationThenWeightsNewSamplesAndResetsAfterIdle() {
        AtomicLong now = new AtomicLong();
        WorkerExecutionMetrics metrics = new WorkerExecutionMetrics(now::get);
        metrics.record(false, Duration.ofMillis(100).toNanos());
        assertEquals(100.0, metrics.snapshot(1).path("ewmaLatencyMillis").doubleValue());

        now.set(Duration.ofSeconds(1).toNanos());
        metrics.record(true, Duration.ofMillis(400).toNanos());
        var weighted = metrics.snapshot(2);
        assertEquals(160.0, weighted.path("ewmaLatencyMillis").doubleValue(), 1e-9);
        assertEquals(2, weighted.path("sampleCount").intValue());
        assertEquals(1, weighted.path("failureCount").intValue());

        now.set(Duration.ofSeconds(60).toNanos());
        assertEquals(1, metrics.snapshot(3).path("sampleCount").intValue());
        now.set(Duration.ofSeconds(61).toNanos());
        var empty = metrics.snapshot(4);
        assertEquals(0, empty.path("sampleCount").intValue());
        assertFalse(empty.has("ewmaLatencyMillis"));
        metrics.record(false, Duration.ofMillis(23).toNanos());
        assertEquals(23.0, metrics.snapshot(5).path("ewmaLatencyMillis").doubleValue());
    }

    @Test
    void recentErrorRateUsesOnlyTheLatestSixtyFourCompletions() {
        WorkerExecutionMetrics metrics = new WorkerExecutionMetrics(() -> 0);
        metrics.record(true, 1);
        for (int i = 0; i < 63; i++) {
            metrics.record(false, 1);
        }
        assertEquals(1, metrics.snapshot(1).path("failureCount").intValue());
        metrics.record(false, 1);
        var snapshot = metrics.snapshot(2);
        assertEquals(64, snapshot.path("sampleCount").intValue());
        assertEquals(0, snapshot.path("failureCount").intValue());
    }

    @Test
    void concurrentRecordersAndReadersSeeCompleteBoundedSnapshots() throws Exception {
        WorkerExecutionMetrics metrics = new WorkerExecutionMetrics(() -> 0);
        Runnable recordFailures = () -> {
            for (int i = 0; i < 2000; i++) {
                metrics.record(true, 1);
            }
        };
        var first = CompletableFuture.runAsync(recordFailures);
        var second = CompletableFuture.runAsync(recordFailures);
        for (int i = 0; i < 2000; i++) {
            var snapshot = metrics.snapshot(i + 1);
            int count = snapshot.path("sampleCount").intValue();
            assertTrue(count >= 0 && count <= 64);
            assertEquals(count, snapshot.path("failureCount").intValue());
            assertEquals(count > 0, snapshot.has("ewmaLatencyMillis"));
        }
        CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
        assertEquals(64, metrics.snapshot(2001).path("sampleCount").intValue());
    }
}
