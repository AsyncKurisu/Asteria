package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;

/** Bounded, actual HTTP/Netty/MySQL workload comparisons. Performance results are observations. */
class CapacityGovernanceE2ETest {
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final int WORKER_CONCURRENCY = 2;
    private static final int WORKER_QUEUE_CAPACITY = 1;
    private static final int BROKER_DISPATCH_CAPACITY = 260;
    private static final Map<String, Integer> HETEROGENEOUS_DELAY =
            Map.of("worker-A", 0, "worker-B", 80, "worker-C", 240);

    @Test
    void adaptiveAndRoundRobinUseIdenticalCounterbalancedWorkloads() throws Exception {
        for (int repetition = 1; repetition <= 2; repetition++) {
            List<String> order = repetition == 1 ? List.of("ROUND_ROBIN", "ADAPTIVE")
                    : List.of("ADAPTIVE", "ROUND_ROBIN");
            try (ClusterFixture fixture = ClusterFixture.capacityGovernance(true)) {
                for (int position = 0; position < order.size(); position++) {
                    if (position > 0) {
                        restartWorkers(fixture);
                    }
                    String policy = order.get(position);
                    warm(fixture, Map.of());
                    measure(fixture, "adaptive", repetition, policy, 8_000, 0, Map.of(),
                            List.of(new LoadPhase("no-op", 12, Collections.nCopies(60, 0))));
                    measure(fixture, "adaptive", repetition, policy, 8_000, 0, Map.of(),
                            List.of(new LoadPhase("fixed-50ms", 12, Collections.nCopies(60, 50))));
                    warm(fixture, HETEROGENEOUS_DELAY);
                    measure(fixture, "adaptive", repetition, policy, 8_000, 0, HETEROGENEOUS_DELAY,
                            List.of(new LoadPhase("long-tail", 12, longTail())));
                }
            }
        }
    }

    @Test
    void backpressureOnAndOffUseTheSameBoundedRateRamp() throws Exception {
        List<LoadPhase> phases = List.of(new LoadPhase("normal", 6, Collections.nCopies(18, 350)),
                new LoadPhase("rising", 18, Collections.nCopies(54, 350)),
                new LoadPhase("peak", 32, Collections.nCopies(96, 350)),
                new LoadPhase("return-to-normal", 6, Collections.nCopies(18, 350)));
        for (boolean enabled : List.of(false, true)) {
            try (ClusterFixture fixture = ClusterFixture.capacityGovernance(enabled)) {
                warm(fixture, Map.of());
                measure(fixture, "backpressure", 1, enabled ? "ENABLED" : "DISABLED",
                        3_500, 1, Map.of(), phases);
            }
        }
    }

    private static List<Integer> longTail() {
        List<Integer> values = new ArrayList<>();
        values.addAll(Collections.nCopies(70, 10));
        values.addAll(Collections.nCopies(20, 100));
        values.addAll(Collections.nCopies(10, 1_000));
        Collections.shuffle(values, new Random(5106));
        return values;
    }

    private static void restartWorkers(ClusterFixture fixture) throws Exception {
        for (ClusterFixture.Child worker : List.copyOf(fixture.workers)) {
            worker.close();
            fixture.restartWorker(worker);
        }
        fixture.registered();
    }

    private static void warm(ClusterFixture fixture, Map<String, Integer> extraDelay) throws Exception {
        for (ClusterFixture.Child worker : fixture.workers) {
            String trigger = fixture.triggerOwned("A", configuration("APPOINT", worker.id, 10, 8_000, 0, extraDelay));
            for (int sample = 0; sample < 5; sample++) {
                assertEquals(worker.id, Phase1E2ETest.task(fixture.completed(trigger, "SUCCESS")).getWorkerId());
            }
        }
        fixture.await(() -> {
            for (ClusterFixture.Child worker : fixture.workers) {
                JsonNode sample = fixture.jvmSample(worker);
                if (sample.path("activeCount").asInt(-1) != 0 || sample.path("queuedCount").asInt(-1) != 0) {
                    return false;
                }
            }
            return true;
        }, "Workers must finish the bounded warmup before measuring");
    }

    private static Map<String, Object> configuration(String policy, String workerId, int durationMillis,
                                                     int timeoutMillis, int maxRetry, Map<String, Integer> extraDelay) {
        Map<String, Object> dispatch = workerId == null ? Map.of("loadBalanceType", policy)
                : Map.of("loadBalanceType", policy, "workerId", workerId);
        return Map.of("dispatch", dispatch,
                "parameters", Map.of("durationMillis", durationMillis, "workerExtraDelayMillis", extraDelay),
                "timeoutMillis", timeoutMillis, "retry", Map.of("maxRetry", maxRetry, "retryIntervalMillis", 300));
    }

    private static void measure(ClusterFixture fixture, String experiment, int repetition, String treatment,
                                int timeoutMillis, int maxRetry, Map<String, Integer> extraDelay,
                                List<LoadPhase> phases) throws Exception {
        String policy = "adaptive".equals(experiment) ? treatment : "ROUND_ROBIN";
        Map<Integer, List<String>> triggers = new LinkedHashMap<>();
        for (LoadPhase phase : phases) {
            for (int duration : phase.durations) {
                if (!triggers.containsKey(duration)) {
                    var config = configuration(policy, null, duration, timeoutMillis, maxRetry, extraDelay);
                    triggers.put(duration, List.of(fixture.triggerOwned("A", config), fixture.triggerOwned("B", config)));
                }
            }
        }
        List<Arrival> arrivals = new ArrayList<>();
        List<Map<String, Object>> profile = new ArrayList<>();
        long durationNanos = 0;
        for (LoadPhase phase : phases) {
            profile.add(Map.of("name", phase.name, "ratePerSecond", phase.rate,
                    "count", phase.durations.size(), "offsetMs", toMillis(durationNanos)));
            for (int index = 0; index < phase.durations.size(); index++) {
                int duration = phase.durations.get(index);
                int side = arrivals.size() % 2;
                arrivals.add(new Arrival(phase.name, duration, triggers.get(duration).get(side),
                        side == 0 ? fixture.a : fixture.b, durationNanos + (index * SECOND / phase.rate)));
            }
            durationNanos += phase.durations.size() * SECOND / phase.rate;
        }
        assertTrue(arrivals.size() <= 200 && durationNanos <= 15 * SECOND, "Hard experiment request and time limits");
        List<String> triggerIds = triggers.values().stream().flatMap(List::stream).toList();
        String placeholders = String.join(",", Collections.nCopies(triggerIds.size(), "?"));
        Object[] parameters = triggerIds.toArray();
        List<Map<String, Object>> telemetry = new ArrayList<>();
        telemetry.add(sample(fixture, 0));
        var sampler = Executors.newSingleThreadScheduledExecutor();
        var publisher = new ThreadPoolExecutor(8, 8, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16),
                new ThreadPoolExecutor.AbortPolicy());
        List<Future<Submission>> responses = new ArrayList<>();
        List<Submission> submissions = new ArrayList<>();
        long zeroNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(150);
        long zeroMillis = System.currentTimeMillis() + 150;
        // Only the sampler writes during the trial. The main thread reads the samples after its termination.
        var measurements = sampler.scheduleWithFixedDelay(() -> {
            try {
                telemetry.add(sample(fixture, toMillis(System.nanoTime() - zeroNanos)));
            } catch (Exception failure) {
                throw new IllegalStateException("Measurement sampler failed", failure);
            }
        }, 150, 200, TimeUnit.MILLISECONDS);
        try {
            for (Arrival arrival : arrivals) {
                awaitPlanned(zeroNanos + arrival.offsetNanos);
                responses.add(publisher.submit((Callable<Submission>) () -> submit(fixture, arrival, zeroNanos)));
            }
            long waitDeadline = zeroNanos + durationNanos + TimeUnit.SECONDS.toNanos(8);
            for (Future<Submission> result : responses) {
                submissions.add(result.get(Math.max(1, waitDeadline - System.nanoTime()), TimeUnit.NANOSECONDS));
            }
            List<Submission> accepted = submissions.stream().filter(submission -> submission.httpStatus == 202).toList();
            for (Submission submission : submissions) {
                assertTrue(submission.httpStatus == 202
                        || submission.httpStatus == 429 && "DELAYED_BACKLOG_FULL".equals(submission.rejection),
                        "Unexpected fire outcome " + submission.json());
            }
            fixture.await(() -> fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id IN ("
                            + placeholders + ") AND status IN ('SUCCESS','FAILED')", Integer.class, parameters)
                            == accepted.size(), Duration.ofSeconds(45), "All accepted experiment Runs must settle");
            if (measurements.isDone()) {
                measurements.get();
                fail("Measurement sampler exited before the experiment settled");
            }
        } finally {
            publisher.shutdownNow();
            sampler.shutdownNow();
            assertTrue(publisher.awaitTermination(8, TimeUnit.SECONDS));
            assertTrue(sampler.awaitTermination(8, TimeUnit.SECONDS));
        }
        telemetry.add(sample(fixture, toMillis(System.nanoTime() - zeroNanos)));
        assertEquals(0, number(telemetry.get(telemetry.size() - 1), "delayedTaskCount"));
        List<Map<String, Object>> tasks = fixture.jdbc.queryForList("""
                SELECT r.id run_id,r.trigger_id,r.status run_status,r.created_at_ms run_created,
                       r.finished_at_ms run_finished,t.id task_id,t.status task_status,
                       t.created_at_ms task_created,t.current_attempt_no,t.retry_count,t.delay_count,
                       t.rejection_reason,t.error_message,t.timeout_at_ms
                  FROM ast_runs r JOIN ast_jobs j ON j.run_id=r.id JOIN ast_tasks t ON t.job_id=j.id
                 WHERE r.trigger_id IN (%s) ORDER BY r.id
                """.formatted(placeholders), parameters);
        List<Map<String, Object>> attempts = fixture.jdbc.queryForList("""
                SELECT r.id run_id,a.task_id,a.attempt_no,a.worker_id,a.status,a.error_code,
                       a.dispatched_at_ms,a.started_at_ms,a.finished_at_ms
                  FROM ast_runs r JOIN ast_jobs j ON j.run_id=r.id JOIN ast_tasks t ON t.job_id=j.id
                  JOIN ast_task_attempts a ON a.task_id=t.id
                 WHERE r.trigger_id IN (%s) ORDER BY r.id,a.attempt_no
                """.formatted(placeholders), parameters);
        long admitted = submissions.stream().filter(submission -> submission.httpStatus == 202).count();
        assertEquals(admitted, tasks.size(), "Each accepted Run persists exactly one Task");
        assertEquals(admitted, submissions.stream().filter(submission -> submission.runId != null)
                .map(submission -> submission.runId).distinct().count());
        assertEquals(tasks.stream().map(row -> row.get("run_id")).collect(java.util.stream.Collectors.toSet()),
                submissions.stream().filter(submission -> submission.runId != null)
                        .map(submission -> submission.runId).collect(java.util.stream.Collectors.toSet()));
        for (Map<String, Object> task : tasks) {
            assertTrue(number(task, "retry_count") <= maxRetry);
            assertTrue(number(task, "delay_count") <= 20);
            assertTrue(number(task, "current_attempt_no") <= 21 + maxRetry);
            assertEquals(timeoutMillis, number(task, "timeout_at_ms") - number(task, "task_created"));
        }
        assertTrue(telemetry.size() > 2, "Must sample the run in addition to the before/after gauges");
        Map<String, Object> summary = summarize(submissions, tasks, attempts, telemetry, durationNanos, zeroMillis);
        fixture.evidence("P5-M6 controlled A/B workload", Map.ofEntries(Map.entry("experiment", experiment),
                Map.entry("repetition", repetition), Map.entry("treatment", treatment), Map.entry("routing", policy),
                Map.entry("phases", profile), Map.entry("workerExtraDelayMillis", extraDelay),
                Map.entry("timeoutMillis", timeoutMillis), Map.entry("maxRetry", maxRetry),
                Map.entry("armStartEpochMillis", zeroMillis),
                Map.entry("submissions", submissions.stream().map(Submission::json).toList()),
                Map.entry("tasks", tasks), Map.entry("attempts", attempts),
                Map.entry("telemetry", telemetry), Map.entry("summary", summary)));
    }

    private static void awaitPlanned(long targetNanos) throws InterruptedException {
        long remaining;
        while ((remaining = targetNanos - System.nanoTime()) > 0) {
            LockSupport.parkNanos(remaining);
            if (Thread.interrupted()) {
                throw new InterruptedException("Arrival generator interrupted");
            }
        }
    }

    private static Submission submit(ClusterFixture fixture, Arrival arrival, long zeroNanos) throws Exception {
        long sentAt = toMillis(System.nanoTime() - zeroNanos);
        var reply = fixture.request(arrival.broker, "POST", "/triggers/" + arrival.trigger + "/fire", null);
        JsonNode body = Json.read(reply.body(), JsonNode.class);
        return new Submission(arrival, sentAt, toMillis(System.nanoTime() - zeroNanos), reply.statusCode(),
                reply.statusCode() == 202 ? body.path("id").asText(null) : null,
                reply.statusCode() == 429 ? body.path("reason").asText(null) : null);
    }

    private static Map<String, Object> sample(ClusterFixture fixture, long offsetMillis) throws Exception {
        Map<String, JsonNode> processes = new LinkedHashMap<>();
        for (ClusterFixture.Child child : List.of(fixture.a, fixture.b)) {
            JsonNode sample = fixture.jvmSample(child);
            assertTrue(sample.path("pendingDispatches").asInt(-1) >= 0);
            assertTrue(sample.path("pendingDispatches").asInt() <= BROKER_DISPATCH_CAPACITY);
            processes.put(child.id, sample);
        }
        for (ClusterFixture.Child worker : fixture.workers) {
            JsonNode sample = fixture.jvmSample(worker);
            assertTrue(sample.path("activeCount").asInt(-1) >= 0);
            assertTrue(sample.path("activeCount").asInt() <= WORKER_CONCURRENCY);
            assertTrue(sample.path("queuedCount").asInt(-1) >= 0);
            assertTrue(sample.path("queuedCount").asInt() <= WORKER_QUEUE_CAPACITY);
            processes.put(worker.id, sample);
        }
        for (JsonNode data : processes.values()) {
            assertTrue(data.path("heapUsedBytes").asLong(-1) >= 0);
            assertTrue(data.path("heapMaxBytes").asLong(-1) > 0);
            assertTrue(data.path("gcCollectionMillis").asLong(-1) >= 0);
        }
        long delayed = fixture.store.delayedTaskCount();
        assertTrue(delayed >= 0 && delayed <= 64, "Persisted global backlog exceeds the configured quota");
        return Map.of("offsetMs", offsetMillis, "delayedTaskCount", delayed, "processes", processes);
    }

    private static Map<String, Object> summarize(List<Submission> submits, List<Map<String, Object>> tasks,
                                                 List<Map<String, Object>> attempts,
                                                 List<Map<String, Object>> samples,
                                                 long durationNanos, long zeroMillis) {
        Map<Object, Long> firstStarts = new LinkedHashMap<>();
        List<Long> dispatchToStart = new ArrayList<>();
        Map<String, Long> work = new LinkedHashMap<>();
        for (var attempt : attempts) {
            if (attempt.get("started_at_ms") instanceof Number timestamp) {
                long started = timestamp.longValue();
                firstStarts.merge(attempt.get("run_id"), started, Math::min);
                dispatchToStart.add(started - number(attempt, "dispatched_at_ms"));
                work.merge((String) attempt.get("worker_id"), 1L, Long::sum);
            }
        }
        List<Long> queue = new ArrayList<>();
        List<Long> endToEnd = new ArrayList<>();
        int completed = 0;
        int terminalRejection = 0;
        int timedOut = 0;
        long highLoadFinish = zeroMillis;
        long lastFinish = zeroMillis;
        var overloadIds = submits.stream().filter(s -> s.runId != null && !"return-to-normal".equals(s.arrival.phase))
                .map(s -> s.runId).collect(java.util.stream.Collectors.toSet());
        for (var task : tasks) {
            long created = number(task, "run_created");
            long finished = number(task, "run_finished");
            Long started = firstStarts.get(task.get("run_id"));
            if (started != null) {
                queue.add(started - number(task, "task_created"));
            }
            endToEnd.add(finished - created);
            lastFinish = Math.max(lastFinish, finished);
            if (overloadIds.contains(task.get("run_id"))) {
                highLoadFinish = Math.max(highLoadFinish, finished);
            }
            if ("SUCCESS".equals(task.get("run_status"))) {
                completed++;
            }
            if (task.get("rejection_reason") != null) {
                terminalRejection++;
            }
            if (String.valueOf(task.get("error_message")).toLowerCase(Locale.ROOT).contains("timeout")
                    || String.valueOf(task.get("error_message")).toLowerCase(Locale.ROOT).contains("timed out")) {
                timedOut++;
            }
        }
        int http429 = (int) submits.stream().filter(s -> s.httpStatus == 429).count();
        long retried = tasks.stream().filter(row -> number(row, "retry_count") > 0).count();
        long everDelayed = tasks.stream().filter(row -> number(row, "delay_count") > 0).count();
        long usedBusinessRetries = tasks.stream().mapToLong(row -> number(row, "retry_count")).sum();
        long typedRefusals = attempts.stream().filter(row -> "REJECTED_BEFORE_START".equals(row.get("error_code"))).count();
        long recovery = submits.stream().filter(s -> "return-to-normal".equals(s.arrival.phase))
                .mapToLong(s -> toMillis(s.arrival.offsetNanos)).min().orElse(-1);
        double spanSeconds = Math.max(toMillis(durationNanos), lastFinish - zeroMillis) / 1_000.0;
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("offered", submits.size());
        metrics.put("admitted", tasks.size());
        metrics.put("success", completed);
        metrics.put("failed", tasks.size() - completed);
        metrics.put("http429", http429);
        metrics.put("terminalRejection", terminalRejection);
        metrics.put("typedQueueRejections", typedRefusals);
        metrics.put("everDelayed", everDelayed);
        metrics.put("attempts", attempts.size());
        metrics.put("businessBudgetDebits", usedBusinessRetries);
        metrics.put("timeoutRate", ratio(timedOut, tasks.size()));
        metrics.put("retryRate", ratio(retried, tasks.size()));
        metrics.put("successThroughput", completed / spanSeconds);
        metrics.put("terminalThroughput", tasks.size() / spanSeconds);
        metrics.put("plannedOfferSeconds", durationNanos / (double) SECOND);
        metrics.put("actualFirstSendMillis", submits.stream().mapToLong(s -> s.sentAt).min().orElseThrow());
        metrics.put("actualLastSendMillis", submits.stream().mapToLong(s -> s.sentAt).max().orElseThrow());
        metrics.put("arrivalLagMs", percentiles(submits.stream().map(s -> s.sentAt - toMillis(s.arrival.offsetNanos)).toList()));
        metrics.put("queueLatencyMs", percentiles(queue));
        metrics.put("dispatchToStartMs", percentiles(dispatchToStart));
        metrics.put("endToEndMs", percentiles(endToEnd));
        metrics.put("startsByWorker", work);
        metrics.put("maxDelayedTasksSampled", samples.stream().mapToLong(row -> number(row, "delayedTaskCount")).max().orElseThrow());
        metrics.put("drainAfterOfferMs", Math.max(0, lastFinish - zeroMillis - toMillis(durationNanos)));
        if (recovery >= 0) {
            metrics.put("overloadCohortDrainAfterReturnMs", Math.max(0, highLoadFinish - zeroMillis - recovery));
        }
        metrics.put("stageResults", stageResults(submits, tasks));
        metrics.putAll(summarizeProcesses(samples));
        return metrics;
    }

    private static Map<String, Object> stageResults(List<Submission> submissions, List<Map<String, Object>> tasks) {
        Map<Object, Map<String, Object>> byRun = new LinkedHashMap<>();
        tasks.forEach(task -> byRun.put(task.get("run_id"), task));
        Map<String, Object> stages = new LinkedHashMap<>();
        for (String phase : submissions.stream().map(s -> s.arrival.phase).distinct().toList()) {
            List<Submission> sent = submissions.stream().filter(s -> phase.equals(s.arrival.phase)).toList();
            List<Map<String, Object>> cohort = sent.stream().filter(s -> s.runId != null)
                    .map(s -> byRun.get(s.runId)).toList();
            long firstSent = sent.stream().mapToLong(s -> s.sentAt).min().orElseThrow();
            long lastSent = sent.stream().mapToLong(s -> s.sentAt).max().orElseThrow();
            double sentRate = (sent.size() - 1) * 1_000.0 / Math.max(1, lastSent - firstSent);
            stages.put(phase, Map.of("offered", sent.size(), "admitted", cohort.size(),
                    "actualOffersPerSecond", sentRate,
                    "success", cohort.stream().filter(task -> "SUCCESS".equals(task.get("run_status"))).count(),
                    "http429", sent.stream().filter(s -> s.httpStatus == 429).count(),
                    "everDelayed", cohort.stream().filter(task -> number(task, "delay_count") > 0).count(),
                    "terminalRejection", cohort.stream().filter(task -> task.get("rejection_reason") != null).count()));
        }
        return stages;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> summarizeProcesses(List<Map<String, Object>> samples) {
        List<Map<String, JsonNode>> processSamples = samples.stream().map(sample ->
                (Map<String, JsonNode>) sample.get("processes")).toList();
        Map<String, Map<String, Object>> processes = new LinkedHashMap<>();
        List<Double> workerMeanOccupancies = new ArrayList<>();
        for (String process : processSamples.get(0).keySet()) {
            List<JsonNode> data = processSamples.stream().map(snapshot -> snapshot.get(process)).toList();
            JsonNode before = data.get(0);
            JsonNode after = data.get(data.size() - 1);
            Map<String, Object> metrics = new LinkedHashMap<>();
            metrics.put("peakSampledHeapBytes", data.stream().mapToLong(node -> node.path("heapUsedBytes").asLong()).max().orElseThrow());
            metrics.put("heapMaxBytes", after.path("heapMaxBytes").asLong());
            metrics.put("gcCollectors", after.path("gcCollectors"));
            metrics.put("gcCollectionCount", after.path("gcCollectionCount").asLong() - before.path("gcCollectionCount").asLong());
            metrics.put("serialGcPauseEstimateMs", after.path("gcCollectionMillis").asLong() - before.path("gcCollectionMillis").asLong());
            if (process.startsWith("worker-")) {
                double occupancy = data.stream().mapToDouble(node -> node.path("activeCount").asDouble() / WORKER_CONCURRENCY)
                        .average().orElseThrow();
                workerMeanOccupancies.add(occupancy);
                metrics.put("meanSampledUtilization", occupancy);
                metrics.put("peakSampledQueue", data.stream().mapToInt(node -> node.path("queuedCount").asInt()).max().orElseThrow());
            } else {
                metrics.put("peakSampledPendingDispatches", data.stream()
                        .mapToInt(node -> node.path("pendingDispatches").asInt()).max().orElseThrow());
            }
            processes.put(process, metrics);
        }
        double mean = workerMeanOccupancies.stream().mapToDouble(Double::doubleValue).average().orElseThrow();
        double variance = workerMeanOccupancies.stream().mapToDouble(sample -> Math.pow(sample - mean, 2)).average().orElseThrow();
        return Map.of("processes", processes, "workerMeanUtilizationVariance", variance);
    }

    private static Map<String, Long> percentiles(List<Long> values) {
        if (values.isEmpty()) {
            return Map.of("n", 0L);
        }
        var sorted = values.stream().sorted().toList();
        return Map.of("n", (long) sorted.size(), "p50", rank(sorted, 0.50),
                "p95", rank(sorted, 0.95), "p99", rank(sorted, 0.99));
    }

    private static long rank(List<Long> sorted, double fraction) {
        return sorted.get((int) Math.ceil(sorted.size() * fraction) - 1);
    }

    private static double ratio(long count, int total) {
        return total == 0 ? 0 : count / (double) total;
    }

    private static long toMillis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    private static long number(Map<String, Object> row, String key) {
        return ((Number) row.get(key)).longValue();
    }

    private static final class LoadPhase {
        private final String name;
        private final int rate;
        private final List<Integer> durations;

        private LoadPhase(String name, int rate, List<Integer> durations) {
            this.name = name;
            this.rate = rate;
            this.durations = durations;
        }
    }

    private static final class Arrival {
        private final String phase;
        private final int duration;
        private final String trigger;
        private final ClusterFixture.Child broker;
        private final long offsetNanos;

        private Arrival(String phase, int duration, String trigger, ClusterFixture.Child broker, long offsetNanos) {
            this.phase = phase;
            this.duration = duration;
            this.trigger = trigger;
            this.broker = broker;
            this.offsetNanos = offsetNanos;
        }
    }

    private static final class Submission {
        private final Arrival arrival;
        private final long sentAt;
        private final long answeredAt;
        private final int httpStatus;
        private final String runId;
        private final String rejection;

        private Submission(Arrival arrival, long sentAt, long answeredAt, int httpStatus, String runId, String rejection) {
            this.arrival = arrival;
            this.sentAt = sentAt;
            this.answeredAt = answeredAt;
            this.httpStatus = httpStatus;
            this.runId = runId;
            this.rejection = rejection;
        }

        private Map<String, Object> json() {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("phase", arrival.phase);
            row.put("targetDurationMs", arrival.duration);
            row.put("brokerId", arrival.broker.id);
            row.put("triggerId", arrival.trigger);
            row.put("plannedMs", toMillis(arrival.offsetNanos));
            row.put("sentMs", sentAt);
            row.put("answeredMs", answeredAt);
            row.put("httpStatus", httpStatus);
            row.put("runId", runId);
            row.put("rejection", rejection);
            return row;
        }
    }
}
