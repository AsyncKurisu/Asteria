package dev.asteria.test;

import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class MetricsE2ETest {
    static String scrape(ClusterFixture fixture, String id) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + fixture.scrapePorts.get(id) + "/metrics");
        var response = fixture.http.send(HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().contains("text/plain"));
        return response.body();
    }

    static double value(String data, String name) {
        return data.lines().filter(line -> line.startsWith("asteria_" + name + "{"))
                .mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)))
                .findFirst().orElseThrow(() -> new AssertionError("Missing " + name + " in " +
                        data.lines().filter(line -> line.startsWith("asteria_")).limit(20).toList()));
    }

    private static Map<String, String> edge(String from, String to) {
        return Map.of("sourceNodeKey", from, "targetNodeKey", to);
    }

    private void verifyAdmission(ClusterFixture f) throws Exception {
        String gate = "metrics-held";
        String trigger = f.trigger(Map.of("dispatch", Map.of("loadBalanceType", "APPOINT", "workerId", "worker-A"),
                "parameters", Map.of("gate", gate), "timeoutMillis", 30000));
        String first = f.fire(trigger);
        String second = f.fire(trigger);
        String third = f.fire(trigger);
        String fourth;
        try {
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_worker_presence WHERE worker_id='worker-A' "
                            + "AND active_count=2 AND queued_count=1 AND available_slots=0", Integer.class) == 1,
                    "Broker sees full pool");
            String worker = scrape(f, "worker-A");
            assertEquals(2, value(worker, "worker_running_tasks"));
            assertEquals(1, value(worker, "worker_queue_length"));
            fourth = f.fire(trigger);
            f.await(() -> value(scrape(f, "A"), "admission_delayed_total") > 0, "Missing admission delay");
            String broker = scrape(f, "A");
            assertEquals(2, broker.lines().filter(l -> l.startsWith("asteria_admission_rejected_total{")
                    && l.contains("reason=")).count());
        } finally {
            f.release(gate);
        }
        for (String id : List.of(first, second, third, fourth)) {
            f.waitRun(id, "SUCCESS");
        }
    }

    @Test
    void committedAttemptsAndCallbacksAcrossRealProcesses() throws Exception {
        try (ClusterFixture f = ClusterFixture.metrics("trace")) {
            String trigger = f.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ADAPTIVE")));
            TaskData task = Phase1E2ETest.task(f.completed(trigger, "SUCCESS"));
            String worker = task.getWorkerId();
            var duplicate = f.control(f.worker(worker), Map.of("command", "duplicate",
                    "taskId", task.getId(), "rpcPort", f.a.rpc));
            assertEquals("DUPLICATE", duplicate.path("disposition").asText());
            String broker = scrape(f, "A");
            for (String name : List.of("task_created_count_total", "task_completed_total", "task_success_total",
                    "attempt_started_total", "admission_admitted_total", "adaptive_selection_count_total",
                    "schedule_latency_seconds_count", "dispatch_latency_seconds_count", "task_e2e_latency_seconds_count")) {
                assertEquals(1, value(broker, name), name);
            }
            assertEquals(64, value(broker, "owned_bucket_count"));
            assertEquals(0, value(broker, "completion_latency_seconds_count"));
            assertEquals(1, value(broker, "timing_clock_unverified_total"));
            String report = scrape(f, worker);
            for (String name : List.of("queue_latency", "execution_duration", "worker_started_rtt",
                    "worker_completion_ack_latency", "worker_report_rtt")) {
                assertEquals(1, value(report, name + "_seconds_count"), name);
                assertTrue(report.contains(name + "_seconds_bucket{"));
            }
            assertEquals(1, value(report, "worker_queue_capacity"));
            assertFalse(report.contains(task.getExecutionId()));
            f.completed(f.trigger(Map.of("parameters", Map.of("failFirst", 1),
                    "dispatch", Map.of("loadBalanceType", "APPOINT", "workerId", "worker-A"),
                    "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 300))), "SUCCESS");
            var failed = f.completed(f.trigger(Map.of("parameters", Map.of("failFirst", 1),
                    "dispatch", Map.of("loadBalanceType", "APPOINT", "workerId", "worker-A"))), "FAILED");
            String after = scrape(f, "A");
            assertEquals(3, value(after, "task_created_count_total"));
            assertEquals(3, value(after, "task_completed_total"));
            assertEquals(3, value(after, "schedule_latency_seconds_count"));
            assertEquals(4, value(after, "attempt_started_total"));
            assertEquals(2, value(after, "attempt_failed_total"));
            assertEquals(1, value(after, "task_failed_total"));
            assertEquals(1, value(after, "task_dead_total"));
            TaskData dead = Phase1E2ETest.task(failed);
            assertEquals(202, f.request(f.a, "POST", "/tasks/" + dead.getId() + "/manual-retry",
                    Map.of("expectedVersion", dead.getVersion(), "operator", "test", "reason", "recovered")).statusCode());
            f.waitRun(failed.getId(), "SUCCESS");
            String replayed = scrape(f, "A");
            assertEquals(1, value(replayed, "task_manual_retry_total"));
            assertEquals(1, value(replayed, "task_manual_completed_total"));
            assertEquals(3, value(replayed, "task_completed_total"));
            f.completed(f.trigger(Map.of("executionMode", "BROADCAST")), "SUCCESS");
            f.workflow(List.of("a", "b"), List.of(edge("start", "a"), edge("a", "b"), edge("b", "end")), false);
            String expanded = scrape(f, "A");
            for (String name : List.of("task_created_count_total", "task_completed_total",
                    "schedule_latency_seconds_count", "task_e2e_latency_seconds_count")) {
                assertEquals(8, value(expanded, name), name);
            }
            String scheduled = f.trigger(Map.of("schedule", Map.of("type", "FIXED_RATE", "intervalMillis", 1000)));
            assertNotNull(f.scheduled(scheduled, 1).get(0).getOccurrenceId());
            String timed = scrape(f, "A");
            assertTrue(value(timed, "schedule_latency_seconds_count") >= 9);
            assertTrue(value(timed, "task_e2e_latency_seconds_count") >= 9);
            assertEquals(0, value(timed, "timing_origin_missing_total"));
            f.await(() -> {
                String logs = Files.readString(f.a.log) + Files.readString(f.worker(worker).log);
                if (!logs.contains("\"event\":\"bucket_recovery_started\"")
                        || !logs.contains("\"event\":\"bucket_activated\"")) {
                    return false;
                }
                return List.of("task_created", "dispatch_requested", "execution_started", "execution_finished",
                        "callback_applied", "task_terminal", "job_aggregated", "run_aggregated").stream()
                        .allMatch(event -> logs.lines().anyMatch(line -> line.contains(task.getExecutionId())
                                && line.contains("\"event\":\"" + event + "\"")));
            }, "Missing correlated lifecycle logs");
            verifyAdmission(f);
        }
    }
}
