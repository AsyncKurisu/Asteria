package dev.asteria.common.metrics;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Opt-in cost of the two meter updates after a matched DispatchAck, without RPC or JDBC. */
class TelemetryHotPathDiagnostic {
    private static final int ITERATIONS = 500_000;

    @Test
    void measureLocalUpdates() throws Exception {
        try (var enabled = Telemetry.open(true, "probe",
                Map.of("asteria.metrics.enabled", "true", "asteria.metrics.port", "0")::get)) {
            long checksum = 0;
            for (int round = 0; round < 10; round++) {
                for (int pass = 0; pass < 2; pass++) {
                    var meters = (round + pass) % 2 == 0 ? Telemetry.OFF : enabled;
                    long start = System.nanoTime();
                    for (int i = 0; i < ITERATIONS; i++) {
                        long sent = System.nanoTime();
                        long elapsed = System.nanoTime() - sent;
                        checksum += elapsed;
                        if (meters.enabled()) {
                            meters.record(Telemetry.Latency.DISPATCH, elapsed);
                            meters.increment(Telemetry.Count.ATTEMPT_DISPATCHED);
                        }
                    }
                    long cost = System.nanoTime() - start;
                    if (round >= 3) {
                        System.out.printf("METER_UPDATES round=%d enabled=%b nsPerPair=%d checksum=%d%n",
                                round, meters.enabled(), cost / ITERATIONS, checksum);
                    }
                }
            }
            var url = URI.create("http://127.0.0.1:" + enabled.port() + "/metrics").toURL();
            try (var stream = url.openStream()) {
                String scrape = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
                for (String name : new String[]{"attempt_dispatched_total", "dispatch_latency_seconds_count"}) {
                    String prefix = "asteria_" + name + "{role=\"broker\"} ";
                    String line = scrape.lines().filter(l -> l.startsWith(prefix)).findFirst().orElseThrow();
                    assertEquals(10L * ITERATIONS, Double.parseDouble(line.substring(prefix.length())));
                }
            }
        }
    }
}
