package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.AttemptStatus;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Test evidence derived from persisted history and observed transport requests, never production metrics. */
final class FaultMetrics {
    private static String runId;
    private static final List<JsonNode> currentResults = new ArrayList<>();

    static void beginRun() {
        runId = UUID.randomUUID().toString();
        currentResults.clear();
    }

    static void summarize() throws Exception {
        Path directory = Path.of("target", "phase3-faults");
        List<JsonNode> scenarios = List.copyOf(currentResults);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("runId", runId);
        result.put("complete", scenarios.size() == 13);
        result.put("scenarios", scenarios);
        for (String key : List.of("recovered_attempt_count", "lease_expired_count",
                "stale_callback_rejected_count", "lease_renew_failure_count")) {
            result.put(key, scenarios.stream().mapToLong(s -> s.path(key).asLong()).sum());
        }
        List<Long> latency = new ArrayList<>();
        scenarios.forEach(s -> s.path("recovery_latency").path("samplesMillis").forEach(v -> latency.add(v.asLong())));
        result.put("recovery_latency", Map.of("samplesMillis", latency,
                "maxMillis", latency.stream().mapToLong(Long::longValue).max().orElse(0)));
        Files.createDirectories(directory);
        Files.writeString(directory.resolve("summary.json"), Json.write(result));
        if (scenarios.size() != 13) {
            throw new AssertionError("Current run has " + scenarios.size() + " successful fault scenarios; expected 13");
        }
    }

    static void write(ClusterFixture fixture, String scenario) throws Exception {
        write(fixture, scenario, false);
    }

    /** Uses committed Bucket activation as an additional eligibility boundary after Broker restart. */
    static void writeAfterBucketActivation(ClusterFixture fixture, String scenario) throws Exception {
        write(fixture, scenario, true);
    }

    private static void write(ClusterFixture fixture, String scenario, boolean requireActivation) throws Exception {
        List<String> tasks = fixture.jdbc.queryForList("SELECT id FROM ast_tasks ORDER BY id", String.class);
        TaskAttemptRepository repository = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        int expired = 0;
        int recovered = 0;
        List<Long> latency = new ArrayList<>();
        List<Map<String, Object>> eligibility = new ArrayList<>();
        List<Map<String, Object>> unrecovered = new ArrayList<>();
        for (String task : tasks) {
            List<TaskAttempt> history = repository.listByTask(task);
            for (int index = 0; index < history.size(); index++) {
                TaskAttempt attempt = history.get(index);
                if (attempt.getStatus() != AttemptStatus.LOST) {
                    continue;
                }
                expired++;
                if (index + 1 < history.size()) {
                    TaskAttempt next = history.get(index + 1);
                    long dispatchAt = next.getDispatchedTime().toEpochMilli();
                    long oldExpiry = attempt.getLeaseExpireAt().toEpochMilli();
                    long sample = dispatchAt - oldExpiry;
                    long eligibleAt = oldExpiry;
                    if (requireActivation) {
                        Long epoch = next.getAuthorizingBucketEpoch();
                        if (epoch == null) {
                            throw new AssertionError("Recovered Attempt has no authorizing Bucket epoch: " + task);
                        }
                        int bucket = fixture.store.runForTask(task).getBucketId();
                        List<Long> activations = fixture.jdbc.query("SELECT activated_at_ms FROM test_bucket_activations "
                                        + "WHERE bucket_id=? AND epoch=?", (rs, row) -> rs.getLong(1), bucket, epoch);
                        if (activations.size() != 1) {
                            throw new AssertionError("Missing unique committed Bucket activation for " + task
                                    + " bucket=" + bucket + " epoch=" + epoch);
                        }
                        long activationAt = activations.get(0);
                        if (dispatchAt < activationAt) {
                            throw new AssertionError("Attempt was dispatched before its Bucket activation: " + task);
                        }
                        eligibleAt = Math.max(oldExpiry, activationAt);
                        eligibility.add(Map.of("taskId", task, "bucketId", bucket, "epoch", epoch,
                                "oldLeaseExpiryMillis", oldExpiry, "bucketActivationMillis", activationAt,
                                "dispatchMillis", dispatchAt, "authorizationWaitMillis", Math.max(0, activationAt - oldExpiry),
                                "eligibleRecoveryMillis", dispatchAt - eligibleAt));
                    }
                    long eligibleLatency = dispatchAt - eligibleAt;
                    if (sample < 0 || eligibleLatency < 0 || eligibleLatency > 15000) {
                        throw new AssertionError("Recovery outside test bound: raw=" + sample
                                + " ms, eligible=" + eligibleLatency + " ms for " + task);
                    }
                    recovered++;
                    latency.add(sample);
                } else {
                    unrecovered.add(Map.of("taskId", task, "attemptNo", attempt.getAttemptNo(),
                            "reason", fixture.jdbc.queryForObject("SELECT status FROM ast_tasks WHERE id=?", String.class, task)));
                }
            }
        }
        Set<String> stale = new HashSet<>();
        Set<String> renewFailed = new HashSet<>();
        for (var worker : fixture.proxies.entrySet()) {
            for (var endpoint : worker.getValue().entrySet()) {
                for (FrameFaultProxy.Frame frame : endpoint.getValue().snapshot()) {
                    String key = worker.getKey() + ":" + endpoint.getKey() + ":" + frame.getConnectionId()
                            + ":" + frame.getRequestId();
                    if (frame.getType() == MessageType.REPORT_ACK
                            && "STALE_ATTEMPT".equals(frame.getPayload().path("rejectionCode").asText())) {
                        stale.add(key);
                    }
                    if ((frame.getType() == MessageType.LEASE_RENEW && frame.isDropped())
                            || (frame.getType() == MessageType.LEASE_RENEW_ACK
                            && (frame.isDropped() || "REJECTED".equals(frame.getPayload().path("disposition").asText())))) {
                        renewFailed.add(key);
                    }
                }
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("scenario", scenario);
        result.put("runId", runId);
        result.put("schema", fixture.schema);
        result.put("recovered_attempt_count", recovered);
        result.put("lease_expired_count", expired);
        result.put("stale_callback_rejected_count", stale.size());
        result.put("lease_renew_failure_count", renewFailed.size());
        result.put("recovery_latency", Map.of("samplesMillis", latency,
                "maxMillis", latency.stream().mapToLong(Long::longValue).max().orElse(0),
                "eligibility", eligibility,
                "unrecovered", unrecovered,
                "noRecoveryReason", expired == 0 ? "No LOST Attempt in this scenario" : "See unrecovered entries"));
        Path directory = Path.of("target", "phase3-faults", runId);
        Files.createDirectories(directory);
        Files.writeString(directory.resolve(scenario + ".json"), Json.write(result));
        currentResults.add(Json.tree(result));
        fixture.evidence("P3-M6 " + scenario, result);
    }

    private FaultMetrics() {
    }
}
