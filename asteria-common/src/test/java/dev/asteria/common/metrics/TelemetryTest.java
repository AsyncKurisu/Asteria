package dev.asteria.common.metrics;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class TelemetryTest {
    private static final Map<String, String> ENABLED = Map.of("asteria.metrics.enabled", "true",
            "asteria.metrics.port", "0");

    private String scrape(Telemetry metrics) throws Exception {
        var uri = URI.create("http://127.0.0.1:" + metrics.port() + "/metrics");
        var response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(uri).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return response.body();
    }

    private static double sample(String text, String series) {
        String line = text.lines().filter(l -> l.startsWith(series + " ")).findFirst().orElseThrow();
        return Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
    }

    @Test
    void fixedSeriesAndCumulativeBucketsUseSeconds() throws Exception {
        try (var metrics = Telemetry.open(false, "worker-secret", ENABLED::get)) {
            String before = scrape(metrics);
            for (int i = 0; i < 10_000; i++) {
                assertFalse(metrics.sampled(UUID.randomUUID().toString()));
                metrics.record(Telemetry.Latency.QUEUE, TimeUnit.MILLISECONDS.toNanos(50));
            }
            metrics.record(Telemetry.Latency.QUEUE, TimeUnit.SECONDS.toNanos(301));
            metrics.record(Telemetry.Latency.QUEUE, -1);
            String after = scrape(metrics);
            assertEquals(before.lines().filter(l -> l.startsWith("asteria_")).count(),
                    after.lines().filter(l -> l.startsWith("asteria_")).count());
            for (String key : new String[]{"worker-secret", "taskId", "runId", "executionId", "requestId", "attemptId"}) {
                assertFalse(after.contains(key));
            }
            String prefix = "asteria_queue_latency_seconds_";
            assertEquals(10001.0, sample(after, prefix + "count{role=\"worker\"}"));
            assertEquals(801.0, sample(after, prefix + "sum{role=\"worker\"}"));
            for (String boundary : new String[]{"0.02", "0.05", "300.0", "+Inf"}) {
                String bucket = after.lines().filter(l -> l.startsWith(prefix + "bucket{")
                        && l.contains("le=\"" + boundary + "\"")).findFirst().orElseThrow();
                assertEquals(switch (boundary) {
                    case "0.02" -> 0.0;
                    case "+Inf" -> 10001.0;
                    default -> 10000.0;
                }, Double.parseDouble(bucket.substring(bucket.lastIndexOf(' ') + 1)), bucket);
            }
            assertEquals(1.0, sample(after, "asteria_timing_invalid_total{role=\"worker\"}"));
        }
    }

    @Test
    void crossHostSamplesRequireLiveClockEvidenceAndExceedCombinedError() throws Exception {
        Instant end = Instant.now();
        try (var metrics = Telemetry.open(true, "A", Map.of("asteria.metrics.enabled", "true",
                "asteria.metrics.port", "0", "asteria.metrics.clock-verified-until", end.plusSeconds(5).toString(),
                "asteria.metrics.clock-error-micros", "200")::get)) {
            metrics.completion(end.minusMillis(5), end);
            metrics.completion(end.minusNanos(200_000), end);
            metrics.completion(end.plusSeconds(1), end);
            metrics.completion(end, end.plusSeconds(6));
            String text = scrape(metrics);
            assertEquals(1.0, sample(text, "asteria_completion_latency_seconds_count{role=\"broker\"}"));
            assertEquals(0.005, sample(text, "asteria_completion_latency_seconds_sum{role=\"broker\"}"));
            assertEquals(2.0, sample(text, "asteria_timing_invalid_total{role=\"broker\"}"));
            assertEquals(1.0, sample(text, "asteria_timing_clock_unverified_total{role=\"broker\"}"));
        }
    }

    @Test
    void listenerIsOptInExclusiveAndReleasedOnClose() {
        assertSame(Telemetry.OFF, Telemetry.open(true, "A", key -> null));
        assertEquals(-1, Telemetry.OFF.port());
        Map<String, String> fixed;
        try (var metrics = Telemetry.open(true, "A", ENABLED::get)) {
            fixed = Map.of("asteria.metrics.enabled", "true", "asteria.metrics.port", "" + metrics.port());
            assertThrows(IllegalStateException.class, () -> Telemetry.open(true, "B", fixed::get));
        }
        try (var metrics = Telemetry.open(true, "B", fixed::get)) {
            assertTrue(metrics.enabled());
        }
    }

    @Test
    void independentLoggingAndDeterministicSampling() {
        for (String rate : new String[]{"0", "1"}) {
            try (var metrics = Telemetry.open(false, "worker", Map.of(
                    "asteria.observability.structured-logging-enabled", "true",
                    "asteria.observability.task-log-sample-rate", rate)::get)) {
                assertFalse(metrics.enabled());
                assertEquals(rate.equals("1"), metrics.sampled("execution"));
            }
        }
    }
}
