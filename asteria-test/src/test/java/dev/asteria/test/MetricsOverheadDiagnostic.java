package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;

/** Opt-in real-process overhead comparison. Not part of normal functional E2E discovery. */
class MetricsOverheadDiagnostic {
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final int LOW = Integer.getInteger("asteria.check.low", 4);
    private static final int HIGH = Integer.getInteger("asteria.check.high", 8);

    @Test
    void compare() throws Exception {
        assertTrue(LOW > 0 && LOW < HIGH && HIGH <= 200);
        if (Boolean.getBoolean("asteria.check.preflight")) {
            trial(0, "on", 5, 5);
            return;
        }
        List<String> modes = List.of("off", "on", "logs");
        for (int round = 0; round < 3; round++) {
            for (int i = 0; i < modes.size(); i++) {
                trial(round + 1, modes.get((i + round) % modes.size()), 30, 30);
            }
        }
    }

    private void trial(int round, String mode, int warm, int segment) throws Exception {
        try (ClusterFixture f = ClusterFixture.metrics(mode)) {
            String[] triggers = new String[6];
            for (int i = 0; i < triggers.length; i++) {
                triggers[i] = f.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                        "timeoutMillis", 15000, "parameters", Map.of("diagnostic", true, "durationMillis", i % 2 * 50)));
            }
            var pool = new ThreadPoolExecutor(8, 8, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(64));
            var scraper = Executors.newSingleThreadScheduledExecutor();
            var samples = new ArrayList<Map<String, Object>>();
            var requests = new ArrayList<Future<Map<String, Object>>>();
            try {
                pool.prestartAllCoreThreads();
                long start = System.nanoTime() + SECOND / 2;
                long epoch = System.currentTimeMillis() + 500;
                var polling = scraper.scheduleAtFixedRate(() -> {
                    long begin = System.nanoTime();
                    Map<String, Object> sample = new LinkedHashMap<>();
                    sample.put("offsetMs", TimeUnit.NANOSECONDS.toMillis(begin - start));
                    try {
                        for (var child : f.children) {
                            sample.put(child.id, f.jvmSample(child));
                            if (!mode.equals("off")) {
                                String metrics = MetricsE2ETest.scrape(f, child.id);
                                sample.put(child.id + "_dropped", MetricsE2ETest.value(metrics, "log_dropped_total"));
                            }
                        }
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                    sample.put("pollMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin));
                    samples.add(sample);
                }, 500, 5000, TimeUnit.MILLISECONDS);
                for (int phase = 0; phase < 3; phase++) {
                    int rate = phase == 2 ? HIGH : LOW;
                    long zero = start + SECOND * (phase == 0 ? 0 : warm + (phase - 1) * segment);
                    for (int i = 0; i < rate * (phase == 0 ? warm : segment); i++) {
                        long due = zero + SECOND * i / rate;
                        waitUntil(due);
                        int index = 2 * phase + i % 2;
                        requests.add(pool.submit(() -> {
                            long sent = System.nanoTime();
                            var reply = f.request(f.a, "POST", "/triggers/" + triggers[index] + "/fire", null);
                            String run = Json.read(reply.body(), JsonNode.class).path("id").asText("");
                            return Map.of("index", index, "runId", run, "status", reply.statusCode(),
                                    "lagUs", (sent - due) / 1000, "rttUs", (System.nanoTime() - sent) / 1000);
                        }));
                    }
                }
                waitUntil(start + SECOND * (warm + 2L * segment));
                var arrivals = new ArrayList<Map<String, Object>>();
                for (var request : requests) {
                    arrivals.add(request.get(10, TimeUnit.SECONDS));
                }
                if (polling.isDone()) {
                    polling.get();
                }
                scraper.shutdown();
                assertTrue(scraper.awaitTermination(10, TimeUnit.SECONDS));
                f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE status NOT IN ('SUCCESS','FAILED')",
                        Integer.class) == 0, Duration.ofSeconds(40), "Unsettled overhead cohort");
                var rows = f.jdbc.queryForList("SELECT id,trigger_id,status,created_at_ms,finished_at_ms FROM ast_runs");
                assertEquals(arrivals.stream().filter(row -> row.get("status").equals(202)).count(), rows.size());
                f.evidence("metrics-overhead", Map.of("round", round, "mode", mode, "requests", arrivals,
                        "runs", rows, "samples", samples, "triggers", triggers, "startMs", epoch,
                        "warm", warm, "segment", segment));
                for (int index = 2; index < 6; index++) {
                    summarize(index, triggers[index], arrivals, rows, epoch + warm * 1000L, segment, round, mode);
                }
            } finally {
                pool.shutdownNow();
                scraper.shutdownNow();
            }
        }
    }

    private static void waitUntil(long due) throws InterruptedException {
        long remaining;
        while ((remaining = due - System.nanoTime()) > 0) {
            LockSupport.parkNanos(remaining);
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
        }
    }

    private static void summarize(int index, String trigger, List<Map<String, Object>> arrivals,
                                  List<Map<String, Object>> rows, long start, int segment, int round, String mode) {
        long from = start + (index / 2 - 1) * segment * 1000L;
        List<Long> latencies = new ArrayList<>();
        int completedInWindow = 0;
        for (var row : rows) {
            if (row.get("trigger_id").equals(trigger) && "SUCCESS".equals(row.get("status"))) {
                long end = ((Number) row.get("finished_at_ms")).longValue();
                latencies.add(end - ((Number) row.get("created_at_ms")).longValue());
                if (end >= from && end < from + segment * 1000L) {
                    completedInWindow++;
                }
            }
        }
        latencies.sort(null);
        var sent = arrivals.stream().filter(row -> row.get("index").equals(index)).toList();
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("round", round);
        summary.put("mode", mode);
        summary.put("rate", index < 4 ? LOW : HIGH);
        summary.put("handler", index % 2 * 50);
        summary.put("sent", sent.size());
        summary.put("rejected", sent.stream().filter(row -> row.get("status").equals(429)).count());
        summary.put("success", latencies.size());
        summary.put("windowSuccess", completedInWindow);
        summary.put("successPerSecond", (double) completedInWindow / segment);
        for (int p : List.of(50, 95, 99)) {
            summary.put("p" + p, latencies.isEmpty() ? null : latencies.get((latencies.size() * p - 1) / 100));
        }
        System.out.println("METRICS_RESULT " + Json.write(summary));
    }
}
