package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.AttemptStatus;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.DelayReason;
import dev.asteria.storage.JobData;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static dev.asteria.test.Phase1E2ETest.appoint;
import static dev.asteria.test.Phase1E2ETest.task;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises durable backpressure and aggregate execution across a real Bucket handoff after a crash. */
class CapacityFailoverE2ETest {
    private static final String BUSY_WORKER = "worker-A";
    private static final String BLOCKER_GATE = "p5-m6-capacity-holder";
    private static final String MERGE_GATE = "p5-m6-merge-retry";
    private static final Duration DISPATCH_SPACING = Duration.ofSeconds(2);

    @Test
    void survivingBrokerRespectsDelayedDeadlinesAndPreservesBroadcastAndDagProgress() throws Exception {
        try (ClusterFixture fixture = ClusterFixture.delayedRecovery(true)) {
            assertEquals(2, fixture.brokerCount);
            assertEquals(3, fixture.workers.size());
            Set<Integer> reserved = new HashSet<>();
            String holder = uniqueTrigger(fixture, reserved, Map.of("dispatch", appoint(BUSY_WORKER),
                    "timeoutMillis", 150_000, "parameters", Map.of("gate", BLOCKER_GATE, "ignoreInterrupt", true)));
            String ordinary = uniqueTrigger(fixture, reserved, Map.of("dispatch", appoint(BUSY_WORKER),
                    "timeoutMillis", 150_000));
            String broadcast = uniqueTrigger(fixture, reserved, Map.of("executionMode", "BROADCAST",
                    "timeoutMillis", 150_000));
            String workflow = diamondTrigger(fixture, reserved);
            FrameFaultProxy sourceLink = fixture.proxy(BUSY_WORKER, "A");
            FrameFaultProxy survivingLink = fixture.proxy(BUSY_WORKER, "B");
            long beforeHolder = System.nanoTime();
            String holderRun = fixture.fire(holder);
            try {
                TaskData holdingTask = task(fixture.store.getRun(holderRun));
                fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(holderRun)).getStatus())
                                && acknowledgedCapacity(sourceLink, 1, beforeHolder)
                                && fixture.calls(fixture.worker(BUSY_WORKER), holdingTask.getId()) == 1,
                        "The source Broker must observe a real full Worker before the workload");

                String ordinaryRun = fixture.fire(ordinary);
                Deferred direct = deferred(fixture, ordinaryRun,
                        task(fixture.store.getRun(ordinaryRun)).getId());
                HttpResponse<String> rejected = fixture.requestWhenOwned(fixture.a, "POST",
                        "/triggers/" + ordinary + "/fire", null, direct.bucket.getId());
                assertEquals(429, rejected.statusCode(), rejected.body());
                assertEquals("DELAYED_BACKLOG_FULL", Json.read(rejected.body(), JsonNode.class).path("reason").asText());
                assertEquals(1, fixture.jdbc.queryForObject(
                        "SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?", Integer.class, ordinary));

                awaitSeparatedAdmission(fixture, direct);
                String broadcastRun = fixture.fire(broadcast);
                Deferred broadcastChild = deferred(fixture, broadcastRun,
                        broadcastTarget(fixture.store.getRun(broadcastRun), BUSY_WORKER).getId());
                fixture.await(() -> List.of("worker-B", "worker-C").stream().allMatch(worker ->
                                "SUCCESS".equals(broadcastTarget(fixture.store.getRun(broadcastRun), worker).getStatus())),
                        "Unpressured Broadcast targets must complete before the crash");
                Map<String, JsonNode> successfulTargets = new LinkedHashMap<>();
                for (String worker : List.of("worker-B", "worker-C")) {
                    String taskId = broadcastTarget(fixture.store.getRun(broadcastRun), worker).getId();
                    successfulTargets.put(taskId, Json.tree(fixture.snapshot(broadcastRun, taskId).attempts));
                }

                awaitSeparatedAdmission(fixture, broadcastChild);
                String workflowRun = fixture.fire(workflow);
                fixture.await(() -> nodeTask(fixture.store.getRun(workflowRun), "left") != null,
                        "The diamond must create its first predecessor Task");
                Deferred predecessor = deferred(fixture, workflowRun,
                        nodeTask(fixture.store.getRun(workflowRun), "left").getId());
                fixture.await(() -> {
                    TaskData right = nodeTask(fixture.store.getRun(workflowRun), "right");
                    return right != null && "SUCCESS".equals(right.getStatus());
                }, "The other diamond predecessor must finish before the crash");
                assertTrue(node(fixture.store.getRun(workflowRun), "merge").getTasks().isEmpty());

                List<Deferred> batch = List.of(direct, broadcastChild, predecessor);
                Instant failureObservedAt = databaseNow(fixture);
                assertTrue(fixture.a.process.destroyForcibly().waitFor(10, TimeUnit.SECONDS));
                fixture.await(() -> batch.stream().allMatch(item -> adopted(fixture, item)),
                        Duration.ofSeconds(30), "The surviving Broker must adopt each delayed Run");
                Instant adoptionObservedAt = databaseNow(fixture);
                for (Deferred item : batch) {
                    var snapshot = fixture.snapshot(item.runId, item.task.getId());
                    assertEquals(Json.tree(item.task), Json.tree(task(snapshot.run, item.task.getId())));
                    assertTrue(snapshot.attempts.isEmpty());
                    assertEquals(1, delayedCount(fixture, item.bucket.getId()));
                }

                long beforeRelease = System.nanoTime();
                fixture.release(BLOCKER_GATE);
                fixture.await(() -> acknowledgedCapacity(survivingLink, 0, beforeRelease),
                        "The surviving Broker must receive a new idle capacity heartbeat");
                assertTrue(databaseNow(fixture).isBefore(direct.task.getNextDispatchAt()),
                        "The recovered capacity must precede the first persisted dispatch deadline");
                Set<String> delayedTaskIds = new HashSet<>();
                batch.forEach(item -> delayedTaskIds.add(item.task.getId()));
                assertFalse(survivingLink.snapshot().stream().anyMatch(frame ->
                        frame.getType() == MessageType.DISPATCH_TASK
                                && delayedTaskIds.contains(frame.getPayload().path("taskId").asText())),
                        "Takeover and restored capacity must not immediately replay a delayed batch");

                fixture.await(() -> {
                    TaskData merge = nodeTask(fixture.store.getRun(workflowRun), "merge");
                    return merge != null && merge.getCurrentAttemptNo() == 2 && "RUNNING".equals(merge.getStatus());
                }, Duration.ofSeconds(65), "The diamond merge must retry one deliberate Handler failure");
                assertStaleMergeCannotProgressDag(fixture, workflowRun);
                fixture.release(MERGE_GATE);

                fixture.await(() -> batch.stream().allMatch(item ->
                                "SUCCESS".equals(fixture.store.getRun(item.runId).getStatus())),
                        Duration.ofSeconds(30), "The ordinary, Broadcast and DAG Runs must reach SUCCESS");
                for (Deferred item : batch) {
                    assertDelayedExecution(fixture, item);
                }
                RunData finishedBroadcast = fixture.store.getRun(broadcastRun);
                assertEquals(Set.of("worker-A", "worker-B", "worker-C"), Set.copyOf(finishedBroadcast.getJobs()
                        .get(0).getTasks().stream().map(TaskData::getTargetWorkerId).toList()));
                for (Map.Entry<String, JsonNode> target : successfulTargets.entrySet()) {
                    var history = fixture.snapshot(broadcastRun, target.getKey()).attempts;
                    assertEquals(target.getValue(), Json.tree(history));
                    assertEquals(1, fixture.calls(fixture.worker(history.get(0).getWorkerId()), target.getKey()));
                }
                RunData finishedWorkflow = fixture.store.getRun(workflowRun);
                JobData merged = node(finishedWorkflow, "merge");
                assertEquals(1, merged.getTasks().size());
                TaskData merge = merged.getTasks().get(0);
                assertEquals(1, merge.getRetryCount());
                assertEquals(2, merge.getCurrentAttemptNo());
                assertEquals(List.of(AttemptStatus.FAILED, AttemptStatus.SUCCESS),
                        fixture.snapshot(workflowRun, merge.getId()).attempts.stream().map(TaskAttempt::getStatus).toList());
                assertEquals(2, fixture.calls(fixture.worker(merge.getWorkerId()), merge.getId()));
                fixture.assertProcessResult(merge);
                assertEquals("SUCCESS", node(finishedWorkflow, "end").getStatus());
                fixture.evidence("failover under bounded admission pressure", Map.of(
                        "failureObservedAt", failureObservedAt, "adoptionObservedAt", adoptionObservedAt,
                        "ordinaryRun", ordinaryRun, "broadcastRun", broadcastRun, "workflowRun", workflowRun,
                        "persistedDelayCount", batch.size(), "preDueDispatchFrames", 0, "manual429", 1,
                        "workload", batch.stream().map(item -> Map.of(
                                "bucket", item.bucket.getId(), "epochBefore", item.bucket.getEpoch(),
                                "epochAfter", fixture.buckets.getBucket(item.bucket.getId()).getEpoch(),
                                "executionId", item.task.getExecutionId(), "nextDispatchAt", item.task.getNextDispatchAt(),
                                "dispatchedAt", fixture.snapshot(item.runId, item.task.getId()).attempts
                                        .get(0).getDispatchedTime())).toList()));
            } finally {
                fixture.release(BLOCKER_GATE);
                fixture.release(MERGE_GATE);
            }
        }
    }

    private static boolean acknowledgedCapacity(FrameFaultProxy link, int active, long since) {
        var frames = link.snapshot();
        Set<List<Long>> requests = new HashSet<>();
        for (FrameFaultProxy.Frame frame : frames) {
            if (frame.getObservedAtNanos() <= since || frame.isDropped()) {
                continue;
            }
            var identity = List.of(frame.getConnectionId(), frame.getRequestId());
            if (frame.getType() == MessageType.HEARTBEAT && frame.getPayload().path("activeCount").asInt(-1) == active
                    && frame.getPayload().path("queuedCount").asInt(-1) == 0) {
                requests.add(identity);
            } else if (frame.getType() == MessageType.HEARTBEAT_ACK && requests.contains(identity)
                    && frame.getPayload().path("accepted").asBoolean()) {
                return true;
            }
        }
        return false;
    }

    private static String uniqueTrigger(ClusterFixture fixture, Set<Integer> reserved,
                                        Map<String, Object> configuration) throws Exception {
        for (int attempt = 0; attempt < 16; attempt++) {
            String trigger = fixture.triggerOwned("A", configuration);
            if (reserved.add(fixture.buckets.bucketFor(trigger))) {
                return trigger;
            }
        }
        throw new IllegalStateException("Could not find a distinct source Bucket for the workload");
    }

    private static String diamondTrigger(ClusterFixture fixture, Set<Integer> reserved) throws Exception {
        String workflow = fixture.json(fixture.a, "POST", "/workflows", Map.of("name", "p5-m6-pressure-diamond"))
                .path("id").asText();
        var nodes = List.of(Map.of("nodeKey", "start", "type", "START"),
                executor("left", BUSY_WORKER, Map.of(), Map.of()),
                executor("right", "worker-B", Map.of(), Map.of()),
                executor("merge", "worker-C", Map.of("failFirst", 1, "gate", MERGE_GATE, "gateAttempt", 2),
                        Map.of("maxRetry", 1, "retryIntervalMillis", 300)),
                Map.of("nodeKey", "end", "type", "END"));
        fixture.json(fixture.a, "PUT", "/workflows/" + workflow + "/draft", Map.of("nodes", nodes, "edges", List.of(
                edge("start", "left"), edge("start", "right"), edge("left", "merge"),
                edge("right", "merge"), edge("merge", "end"))));
        fixture.json(fixture.a, "POST", "/workflows/" + workflow + "/publish", null);
        return uniqueTrigger(fixture, reserved, Map.of("targetType", "WORKFLOW", "workflowId", workflow,
                "workflowRevision", 1));
    }

    private static Map<String, Object> executor(String key, String worker,
                                                 Map<String, Object> parameters, Map<String, Object> retry) {
        return Map.of("nodeKey", key, "type", "EXECUTOR", "executor", Map.of(
                "applicationName", "phase1-e2e", "executorName", "execute", "dispatch", appoint(worker),
                "timeoutMillis", 150_000, "parameters", parameters, "retry", retry));
    }

    private static Map<String, String> edge(String from, String to) {
        return Map.of("sourceNodeKey", from, "targetNodeKey", to);
    }

    private static Deferred deferred(ClusterFixture fixture, String runId, String taskId) throws Exception {
        fixture.await(() -> "DELAYED".equals(task(fixture.store.getRun(runId), taskId).getStatus()),
                "Full capacity must persist a delayed Task");
        var snapshot = fixture.snapshot(runId, taskId);
        TaskData delayed = task(snapshot.run, taskId);
        assertEquals(DelayReason.TEMPORARILY_OVERLOADED, delayed.getDelayReason());
        assertEquals(0, delayed.getRetryCount());
        assertEquals(0, delayed.getCurrentAttemptNo());
        assertEquals(1, delayed.getDelayCount());
        assertTrue(snapshot.attempts.isEmpty());
        assertNotNull(delayed.getNextDispatchAt());
        return new Deferred(runId, delayed, fixture.buckets.getBucket(snapshot.run.getBucketId()));
    }

    private static void awaitSeparatedAdmission(ClusterFixture fixture, Deferred previous) throws Exception {
        Instant nextAdmission = previous.task.getUpdatedTime().plus(DISPATCH_SPACING);
        fixture.await(() -> !databaseNow(fixture).isBefore(nextAdmission),
                "Use separated database due times so resumed tasks do not compete for a single Worker slot");
    }

    private static boolean adopted(ClusterFixture fixture, Deferred item) {
        BucketData bucket = fixture.buckets.getBucket(item.bucket.getId());
        RunData run = fixture.store.getRun(item.runId);
        return "B".equals(bucket.getOwnerBrokerId()) && "ACTIVE".equals(bucket.getState())
                && bucket.getEpoch() > item.bucket.getEpoch()
                && "B".equals(run.getBrokerId()) && Long.valueOf(bucket.getEpoch()).equals(run.getOwnerEpoch());
    }

    private static int delayedCount(ClusterFixture fixture, int bucketId) {
        return fixture.jdbc.queryForObject("SELECT delayed_task_count FROM ast_buckets WHERE id=?", Integer.class,
                bucketId);
    }

    private static void assertDelayedExecution(ClusterFixture fixture, Deferred item) throws Exception {
        var snapshot = fixture.snapshot(item.runId, item.task.getId());
        TaskData finished = task(snapshot.run, item.task.getId());
        assertEquals(item.task.getExecutionId(), finished.getExecutionId());
        assertEquals(item.task.getTimeoutAt(), finished.getTimeoutAt());
        assertEquals(1, finished.getDelayCount());
        assertEquals(0, finished.getRetryCount());
        assertEquals(1, finished.getCurrentAttemptNo());
        assertEquals(1, snapshot.attempts.size());
        TaskAttempt actual = snapshot.attempts.get(0);
        assertEquals(AttemptStatus.SUCCESS, actual.getStatus());
        assertFalse(actual.getDispatchedTime().isBefore(item.task.getNextDispatchAt()));
        assertEquals(snapshot.run.getOwnerEpoch(), actual.getAuthorizingBucketEpoch());
        assertEquals(1, fixture.calls(fixture.worker(BUSY_WORKER), finished.getId()));
        fixture.assertProcessResult(finished);
        assertEquals(0, delayedCount(fixture, item.bucket.getId()));
    }

    private static void assertStaleMergeCannotProgressDag(ClusterFixture fixture, String runId) throws Exception {
        TaskData merge = nodeTask(fixture.store.getRun(runId), "merge");
        assertNotNull(merge);
        var before = fixture.snapshot(runId, merge.getId());
        assertEquals(List.of(AttemptStatus.FAILED, AttemptStatus.RUNNING),
                before.attempts.stream().map(TaskAttempt::getStatus).toList());
        assertEquals("WAITING", node(before.run, "end").getStatus());
        String workerId = merge.getWorkerId();
        ClusterFixture.Child worker = fixture.worker(workerId);
        JsonNode stale = fixture.control(worker, Map.of("command", "stale-success", "taskId", merge.getId(),
                "attemptNo", 1, "rpcPort", fixture.workerPort(workerId, "B")));
        assertEquals("REJECTED", stale.path("disposition").asText(), stale.toString());
        assertEquals("STALE_ATTEMPT", stale.path("rejectionCode").asText(), stale.toString());
        var after = fixture.snapshot(runId, merge.getId());
        assertEquals(Json.tree(before.attempts.get(0)), Json.tree(after.attempts.get(0)));
        assertEquals("RUNNING", nodeTask(after.run, "merge").getStatus());
        assertEquals("WAITING", node(after.run, "end").getStatus());
        assertFalse("SUCCESS".equals(after.run.getStatus()));
        fixture.evidence("stale result cannot release a recovered diamond successor", Map.of(
                "run", runId, "taskId", merge.getId(), "executionId", merge.getExecutionId(),
                "currentAttemptNo", merge.getCurrentAttemptNo(), "ack", stale));
    }

    private static TaskData broadcastTarget(RunData run, String target) {
        return run.getJobs().get(0).getTasks().stream().filter(task -> target.equals(task.getTargetWorkerId()))
                .findFirst().orElseThrow();
    }

    private static JobData node(RunData run, String key) {
        return run.getJobs().stream().filter(job -> key.equals(job.getNodeKey())).findFirst().orElseThrow();
    }

    private static TaskData nodeTask(RunData run, String key) {
        List<TaskData> tasks = node(run, key).getTasks();
        return tasks.isEmpty() ? null : tasks.get(0);
    }

    private static Instant databaseNow(ClusterFixture fixture) {
        return Instant.ofEpochMilli(fixture.jdbc.queryForObject(
                "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class));
    }

    private static final class Deferred {
        private final String runId;
        private final TaskData task;
        private final BucketData bucket;

        private Deferred(String runId, TaskData task, BucketData bucket) {
            this.runId = runId;
            this.task = task;
            this.bucket = bucket;
        }
    }
}
