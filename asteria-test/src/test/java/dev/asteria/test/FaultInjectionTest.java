package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.AttemptStatus;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Phase 3 faults against five actual JVMs, real TCP and a fresh MySQL schema per scenario. */
class FaultInjectionTest {
    @BeforeAll
    static void beginEvidenceRun() {
        FaultMetrics.beginRun();
    }

    @AfterAll
    static void summarizeEvidence() throws Exception {
        FaultMetrics.summarize();
    }

    @Test
    void heartbeatLossDoesNotExpireAnOtherwiseRenewingExecution() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            f.proxy("worker-A", "A").setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT);
            f.proxy("worker-A", "B").setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT);
            String trigger = f.trigger(Map.of("dispatch", appoint("worker-A"), "parameters", gate("heartbeat", false)));
            String run = f.fire(trigger);
            TaskData first = running(f, run);
            TaskAttempt initial = attempt(f, first, 1);
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_worker_presence WHERE worker_id='worker-A' AND online=TRUE", Integer.class) == 0,
                    "Both Brokers must mark heartbeat-only loss OFFLINE");
            assertTrue(dbNow(f) > initial.getLeaseExpireAt().toEpochMilli());
            assertTrue(attempt(f, first, 1).getLeaseRenewSeq() >= 3);
            assertEquals(AttemptStatus.RUNNING, attempt(f, first, 1).getStatus());
            assertEquals(0, task(f.completed(trigger, "FAILED")).getCurrentAttemptNo());
            f.release("heartbeat");
            f.waitRun(run, "SUCCESS");
            assertEquals(List.of(AttemptStatus.SUCCESS), statuses(f, first));
            f.proxy("worker-A", "A").setDropPredicate(frame -> false);
            f.proxy("worker-A", "B").setDropPredicate(frame -> false);
            f.registered();
            FaultMetrics.write(f, "heartbeat-only-loss");
        }
    }

    @Test
    void workerKillWaitsForLeaseThenRecoversOnAnotherProcess() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            BrokerHaMetrics.installAudits(f.jdbc);
            String run = f.fire(f.trigger(retryGate("kill", false)));
            TaskData first = running(f, run);
            TaskAttempt grant = attempt(f, first, 1);
            var victim = f.worker(first.getWorkerId());
            long fault = dbNow(f);
            victim.process.destroyForcibly();
            assertTrue(victim.process.waitFor(5, TimeUnit.SECONDS));
            long confirmed = dbNow(f);
            assertBeforeExpiryNoRetry(f, first, grant);
            RunData completed = f.waitRun(run, "SUCCESS");
            assertNotEquals(first.getWorkerId(), task(completed).getWorkerId());
            assertRecovery(f, first);
            DeliveryEvidence.worker(f, "worker-kill", first, fault, confirmed);
            FaultMetrics.write(f, "worker-kill");
        }
    }

    @Test
    void shortRealJvmPauseKeepsTheSameAttempt() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            String run = f.fire(f.trigger(Map.of("dispatch", appoint("worker-A"), "parameters", gate("short-pause", false))));
            TaskData first = running(f, run);
            TaskAttempt before = attempt(f, first, 1);
            try (JvmPause pause = f.pause(first.getWorkerId())) {
                long pausedAt = dbNow(f);
                f.await(() -> dbNow(f) >= pausedAt + 300, "Real VM remains paused for a database-observed interval");
                assertTrue(dbNow(f) < before.getLeaseExpireAt().toEpochMilli());
                assertEquals(1, history(f, first).size());
                pause.resume();
            }
            f.await(() -> attempt(f, first, 1).getLeaseRenewSeq() > before.getLeaseRenewSeq(), "Same Attempt resumes renewal");
            f.release("short-pause");
            f.waitRun(run, "SUCCESS");
            assertEquals(List.of(AttemptStatus.SUCCESS), statuses(f, first));
            FaultMetrics.write(f, "worker-pause-short");
        }
    }

    @Test
    void longRealJvmPauseLosesOwnershipAndLateSuccessCannotCompleteRetry() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            BrokerHaMetrics.installAudits(f.jdbc);
            Map<String, Object> config = retryGate("long-pause", true);
            config.put("parameters", Map.of("gate", "long-pause", "gateByAttempt", true, "ignoreInterrupt", true));
            String run = f.fire(f.trigger(config));
            TaskData first = running(f, run);
            long fault = dbNow(f);
            long confirmed;
            try (JvmPause pause = f.pause(first.getWorkerId())) {
                confirmed = dbNow(f);
                f.await(() -> current(f, first).getCurrentAttemptNo() == 2 && "RUNNING".equals(current(f, first).getStatus()),
                        "Paused JVM must lose Lease before another process executes Attempt 2");
                assertEquals(AttemptStatus.LOST, attempt(f, first, 1).getStatus());
                assertNotEquals(first.getWorkerId(), current(f, first).getWorkerId());
                pause.resume();
                assertStaleDoesNotChangeBusiness(f, run, first);
            }
            f.release("long-pause:1");
            f.release("long-pause:2");
            f.waitRun(run, "SUCCESS");
            assertRecovery(f, first);
            DeliveryEvidence.worker(f, "worker-pause", first, fault, confirmed);
            FaultMetrics.write(f, "worker-pause-long");
        }
    }

    @Test
    void actualTcpCloseCooperativelyStopsButStillWaitsForLease() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            String run = f.fire(f.trigger(retryGate("tcp-close", false)));
            TaskData first = running(f, run);
            TaskAttempt grant = attempt(f, first, 1);
            f.proxy(first.getWorkerId(), owner(f, run)).closeConnections();
            f.await(() -> f.control(f.worker(first.getWorkerId()), Map.of("command", "status")).path("active").asInt() == 0,
                    "Original connection close interrupts cooperative Handler");
            assertBeforeExpiryNoRetry(f, first, grant);
            f.waitRun(run, "SUCCESS");
            assertRecovery(f, first);
            FaultMetrics.write(f, "tcp-close");
        }
    }

    @Test
    void openTcpPartitionAndRpcTimeoutNeverCauseImmediateRetry() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            String run = f.fire(f.trigger(retryGate("partition", true)));
            TaskData first = running(f, run);
            TaskAttempt grant = attempt(f, first, 1);
            FrameFaultProxy proxy = f.proxy(first.getWorkerId(), owner(f, run));
            JsonNode originalConnections = f.control(f.worker(first.getWorkerId()), Map.of("command", "status")).path("connections");
            proxy.setBlocked(true);
            long blockedAt = dbNow(f);
            f.await(() -> dbNow(f) >= blockedAt + 600, "Partition lasts beyond the 300ms request timeout");
            assertBeforeExpiryNoRetry(f, first, grant);
            assertEquals(originalConnections,
                    f.control(f.worker(first.getWorkerId()), Map.of("command", "status")).path("connections"),
                    "Partition must preserve original TCP connections rather than simulate a disconnect");
            f.waitRun(run, "SUCCESS");
            proxy.setBlocked(false);
            assertStaleDoesNotChangeBusiness(f, run, first);
            f.release("partition");
            assertRecovery(f, first);
            FaultMetrics.write(f, "open-network-partition");
        }
    }

    @Test
    void droppedTerminalRequestsStopRenewalAndEventuallyRecover() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            BrokerHaMetrics.installAudits(f.jdbc);
            String run = f.fire(f.trigger(retryGate("lost-result", false)));
            TaskData first = running(f, run);
            FrameFaultProxy proxy = f.proxy(first.getWorkerId(), owner(f, run));
            proxy.setDropPredicate(frame -> frame.getType() == MessageType.TASK_SUCCESS
                    && frame.getPayload().path("taskId").asText().equals(first.getId())
                    && frame.getPayload().path("attemptNo").asInt() == 1);
            long fault = dbNow(f);
            f.release("lost-result");
            f.await(() -> proxy.snapshot().stream().anyMatch(frame -> frame.isDropped()
                    && frame.getType() == MessageType.TASK_SUCCESS), "Actual terminal request is lost");
            long confirmed = dbNow(f);
            TaskAttempt endedLocally = attempt(f, first, 1);
            assertBeforeExpiryNoRetry(f, first, endedLocally);
            f.waitRun(run, "SUCCESS");
            assertRecovery(f, first);
            assertEquals(endedLocally.getLeaseRenewSeq(), attempt(f, first, 1).getLeaseRenewSeq(),
                    "Worker completion must stop renewals even while its result is lost");
            proxy.setDropPredicate(frame -> false);
            assertStaleDoesNotChangeBusiness(f, run, first);
            DeliveryEvidence.worker(f, "callback-lost", first, fault, confirmed);
            FaultMetrics.write(f, "lost-result-request");
        }
    }

    @Test
    void lostTerminalAckDoesNotDropStartedAckOrRepeatFeedback() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            String trigger = f.trigger(Map.of("schedule", Map.of("type", "FIXED_DELAY", "intervalMillis", 60000),
                    "parameters", Map.of("gate", "lost-ack")));
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?", Integer.class, trigger) == 1,
                    "First automatic Fixed Delay Run appears");
            String run = f.jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=?", String.class, trigger);
            TaskData first = running(f, run);
            FrameFaultProxy proxy = f.proxy(first.getWorkerId(), owner(f, run));
            proxy.setDropPredicate(frame -> frame.getType() == MessageType.REPORT_ACK
                    && frame.getRequestType() == MessageType.TASK_SUCCESS);
            f.release("lost-ack");
            f.waitRun(run, "SUCCESS");
            f.await(() -> Boolean.TRUE.equals(f.jdbc.queryForObject(
                    "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run)),
                    "Schedule owner must consume the completion fact");
            String before = businessSnapshot(f, run);
            long due = f.jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE trigger_id=?", Long.class, trigger);
            long expiry = attempt(f, first, 1).getLeaseExpireAt().toEpochMilli();
            f.await(() -> dbNow(f) > expiry + 400, "Wait beyond original grant after persisted terminal success");
            assertEquals(before, businessSnapshot(f, run));
            assertEquals(due, f.jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE trigger_id=?", Long.class, trigger));
            assertTrue(proxy.snapshot().stream().filter(frame -> frame.isDropped()
                    && frame.getType() == MessageType.REPORT_ACK).count() >= 2, "Terminal ACK retries are actually dropped");
            assertTrue(proxy.snapshot().stream().noneMatch(frame -> frame.isDropped()
                    && frame.getRequestType() == MessageType.TASK_STARTED), "STARTED ACK must not be faulted");
            assertEquals(List.of(AttemptStatus.SUCCESS), statuses(f, first));
            f.disable(trigger);
            FaultMetrics.write(f, "lost-result-ack");
        }
    }

    @Test
    void unconfirmedCancelSettlesLostAndDeadAfterTotalDeadline() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            String run = f.fire(f.trigger(Map.of("timeoutMillis", 1600,
                    "retry", Map.of("maxRetry", 3, "retryIntervalMillis", 100),
                    "parameters", gate("cancel-no-stop", true))));
            TaskData first = running(f, run);
            f.proxy(first.getWorkerId(), owner(f, run)).setDropPredicate(frame -> frame.getType() == MessageType.CANCEL_TASK);
            f.await(() -> "UNKNOWN".equals(current(f, first).getStatus()), "Unconfirmed stop remains UNKNOWN before Lease expires");
            assertEquals(1, history(f, first).size());
            f.waitRun(run, "FAILED");
            assertEquals("DEAD", current(f, first).getStatus());
            assertEquals(List.of(AttemptStatus.LOST), statuses(f, first));
            f.release("cancel-no-stop");
            FaultMetrics.write(f, "cancel-without-stop-confirmation");
        }
    }

    @Test
    void independentRecoveryConnectionsRevokeExactlyOnceAndOtherOwnerRejects() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            String run = f.fire(f.trigger(retryGate("scanner-race", true)));
            TaskData first = running(f, run);
            String owner = owner(f, run);
            f.proxy(first.getWorkerId(), owner).setBlocked(true);
            f.control(f.broker(owner), Map.of("command", "stop-recovery"));
            f.await(() -> dbNow(f) >= attempt(f, first, 1).getLeaseExpireAt().toEpochMilli(),
                    "Database Execution Lease reaches expiry");
            assertFalse(f.control(f.broker(owner.equals("A") ? "B" : "A"),
                    Map.of("command", "scope", "taskId", first.getId())).path("current").asBoolean(),
                    "Another Broker has no authorization for this Run");
            String key = f.control(f.broker(owner), Map.of("command", "capture-expiry", "taskId", first.getId()))
                    .path("key").asText();
            JsonNode outcomes = f.control(f.broker(owner), Map.of("command", "race", "key", key));
            assertEquals(1, List.of(outcomes.path("first"), outcomes.path("second")).stream()
                    .filter(value -> "APPLIED".equals(value.path("disposition").asText())).count());
            assertEquals(1, current(f, first).getRetryCount());
            assertEquals(AttemptStatus.LOST, attempt(f, first, 1).getStatus());
            f.proxy(first.getWorkerId(), owner).setBlocked(false);
            f.release("scanner-race");
            f.waitRun(run, "SUCCESS");
            assertRecovery(f, first);
            FaultMetrics.write(f, "recovery-scanner-concurrency");
        }
    }

    @Test
    void broadcastOnlyRecoversTheTargetWhoseResultWasLost() throws Exception {
        // Concurrent STARTED transactions share a Run lock. This scenario isolates
        // terminal-report loss from the separately documented STARTED-ACK timeout risk.
        try (ClusterFixture f = new ClusterFixture(true, 1500)) {
            String trigger = f.trigger(Map.of("executionMode", "BROADCAST",
                    "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                    "parameters", Map.of("gate", "broadcast-fault", "gateWorker", "worker-A", "gateAttempt", 1)));
            String run = f.fire(trigger);
            f.await(() -> f.store.getRun(run).getJobs().get(0).getTasks().stream()
                    .filter(t -> "SUCCESS".equals(t.getStatus())).count() == 2, "Other two targets complete");
            TaskData first = f.store.getRun(run).getJobs().get(0).getTasks().stream()
                    .filter(t -> "worker-A".equals(t.getWorkerId())).findFirst().orElseThrow();
            assertEquals("RUNNING", first.getStatus(), "Targeted first Attempt must still be executing before injection");
            assertEquals(1, first.getCurrentAttemptNo());
            Map<String, String> successful = new HashMap<>();
            f.store.getRun(run).getJobs().get(0).getTasks().stream().filter(t -> "SUCCESS".equals(t.getStatus()))
                    .forEach(t -> successful.put(t.getId(), Json.write(history(f, t))));
            assertEquals(2, successful.size());
            for (TaskData target : f.store.getRun(run).getJobs().get(0).getTasks()) {
                assertEquals(1, history(f, target).size(), "No unrelated recovery may contaminate this single-target scenario");
                assertNotEquals(AttemptStatus.LOST, attempt(f, target, 1).getStatus());
            }
            FrameFaultProxy proxy = f.proxy("worker-A", owner(f, run));
            proxy.setDropPredicate(frame -> frame.getType() == MessageType.TASK_SUCCESS
                    && frame.getPayload().path("taskId").asText().equals(first.getId())
                    && frame.getPayload().path("attemptNo").asInt() == 1);
            f.release("broadcast-fault");
            f.await(() -> proxy.snapshot().stream().anyMatch(frame -> frame.isDropped()
                            && frame.getType() == MessageType.TASK_SUCCESS
                            && frame.getPayload().path("taskId").asText().equals(first.getId())),
                    "The exact target terminal request must actually be dropped");
            RunData done = f.waitRun(run, "SUCCESS");
            assertRecovery(f, first);
            assertEquals(3, done.getJobs().get(0).getTasks().stream().map(TaskData::getExecutionId).distinct().count());
            for (TaskData t : done.getJobs().get(0).getTasks()) {
                if (successful.containsKey(t.getId())) {
                    assertEquals(List.of(AttemptStatus.SUCCESS), statuses(f, t));
                    assertEquals(successful.get(t.getId()), Json.write(history(f, t)));
                }
            }
            TaskData other = done.getJobs().get(0).getTasks().stream()
                    .filter(t -> successful.containsKey(t.getId())).findFirst().orElseThrow();
            assertDuplicateUnchanged(f, run, other);
            FaultMetrics.write(f, "broadcast-single-target-loss");
        }
    }

    @Test
    void staleDagNodeDoesNotReleaseSuccessorsAndDuplicateSuccessDoesNotReleaseTwice() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true)) {
            String flow = f.json(f.a, "POST", "/workflows", Map.of("name", "fault-diamond")).path("id").asText();
            List<Map<String, Object>> nodes = new ArrayList<>();
            nodes.add(Map.of("nodeKey", "start", "type", "START"));
            for (String node : List.of("a", "b", "c", "d")) {
                Map<String, Object> executor = new HashMap<>(Map.of("applicationName", "phase1-e2e", "executorName", "execute",
                        "parameters", Map.of(), "dispatch", appoint(node.equals("c") ? "worker-B" : "worker-A")));
                if (node.equals("a")) {
                    executor.put("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"));
                    executor.put("parameters", Map.of("gate", "dag-fault", "gateByAttempt", true, "ignoreInterrupt", true));
                    executor.put("retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200));
                }
                nodes.add(Map.of("nodeKey", node, "type", "EXECUTOR", "executor", executor));
            }
            nodes.add(Map.of("nodeKey", "end", "type", "END"));
            f.json(f.a, "PUT", "/workflows/" + flow + "/draft", Map.of("nodes", nodes, "edges", List.of(
                    edge("start", "a"), edge("a", "b"), edge("a", "c"), edge("b", "d"), edge("c", "d"), edge("d", "end"))));
            f.json(f.a, "POST", "/workflows/" + flow + "/publish", null);
            String run = f.fire(f.trigger(Map.of("targetType", "WORKFLOW", "workflowId", flow, "workflowRevision", 1)));
            f.await(() -> "RUNNING".equals(node(f.store.getRun(run), "a").getStatus()), "First DAG node runs");
            TaskData first = node(f.store.getRun(run), "a");
            FrameFaultProxy proxy = f.proxy(first.getWorkerId(), owner(f, run));
            proxy.setDropPredicate(frame -> frame.getType() == MessageType.LEASE_RENEW
                    && frame.getPayload().path("attemptNo").asInt() == 1);
            f.await(() -> current(f, first).getCurrentAttemptNo() == 2 && "RUNNING".equals(current(f, first).getStatus()), "Same node retries");
            assertStaleDoesNotChangeBusiness(f, run, first);
            assertTrue(f.store.getRun(run).getJobs().stream().filter(job -> List.of("b", "c", "d").contains(job.getNodeKey()))
                    .allMatch(job -> job.getTasks().isEmpty()));
            f.release("dag-fault:1");
            f.release("dag-fault:2");
            f.waitRun(run, "SUCCESS");
            assertDuplicateUnchanged(f, run, node(f.store.getRun(run), "b"));
            TaskData d = node(f.store.getRun(run), "d");
            String before = businessSnapshot(f, run);
            JsonNode duplicate = f.control(f.worker(d.getWorkerId()), Map.of("command", "duplicate", "taskId", d.getId(),
                    "rpcPort", f.workerPort(d.getWorkerId(), owner(f, run))));
            assertEquals("DUPLICATE", duplicate.path("disposition").asText());
            assertEquals(before, businessSnapshot(f, run));
            for (String key : List.of("a", "b", "c", "d")) {
                var jobs = f.store.getRun(run).getJobs().stream().filter(job -> key.equals(job.getNodeKey())).toList();
                assertEquals(1, jobs.size());
                assertEquals(1, jobs.get(0).getTasks().size());
                DeliveryEvidence.zero(f, "duplicate_dag_successor_release", key, jobs.get(0).getTasks().size() - 1);
            }
            FaultMetrics.write(f, "dag-stale-and-duplicate");
        }
    }

    @Test
    void stableBrokerRestartRecoversOnlyItsOwnBucketsAndPreservesHistory() throws Exception {
        // This positive recovery case isolates restart from deliberately short RPC-loss fixtures.
        try (ClusterFixture f = new ClusterFixture(3000, 3000, Duration.ofSeconds(12), 8)) {
            String run = null;
            JsonNode original = null;
            Throwable testFailure = null;
            try {
                Map<String, Object> configuration = retryGate("broker-restart", false);
                // Recovery starts before workers finish reconnecting after Broker startup.
                // Preserve the single retry budget while allowing its candidates to register.
                configuration.put("retry", Map.of("maxRetry", 1, "retryIntervalMillis", 2000));
                run = f.fire(f.trigger(configuration));
                TaskData first = running(f, run);
                original = Json.tree(Map.of("run", f.store.getRun(run), "task", first,
                        "attempts", history(f, first)));
                List<String> owners = f.owners();
                String owner = owner(f, run);
                f.auditBucketActivations();
                var previous = f.broker(owner);
                long oldPid = previous.process.pid();
                previous.process.destroyForcibly();
                assertTrue(previous.process.waitFor(5, TimeUnit.SECONDS));
                var restarted = f.launchBroker(previous.id, previous.http, previous.rpc);
                if (owner.equals("A")) {
                    f.a = restarted;
                } else {
                    f.b = restarted;
                }
                f.ready(restarted);
                f.registered();
                // RPC readiness does not imply that the restarted session has recovered every Bucket.
                // Preserve the separate business completion and post-activation latency assertions.
                f.awaitCurrentBrokerBuckets(restarted);
                f.waitRun(run, "SUCCESS");
                assertNotEquals(oldPid, restarted.process.pid());
                assertEquals(owners, f.owners());
                assertEquals(owner, owner(f, run));
                assertRecovery(f, first);
                FaultMetrics.writeAfterBucketActivation(f, "stable-broker-restart");
            } catch (Exception | AssertionError failure) {
                testFailure = failure;
                throw failure;
            } finally {
                try {
                    recordStableRestartEvidence(f, run, original, testFailure);
                } catch (Exception | AssertionError captureFailure) {
                    if (testFailure != null) {
                        testFailure.addSuppressed(captureFailure);
                    } else {
                        throw captureFailure;
                    }
                }
            }
        }
    }

    /** Captures this scenario before close drops its database and stops its transport observers. */
    private static void recordStableRestartEvidence(ClusterFixture f, String run, JsonNode original,
                                                   Throwable testFailure) throws Exception {
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("outcome", testFailure == null ? "SUCCESS" : "FAILURE");
        details.put("runId", run);
        details.put("original", original);
        details.put("settings", Map.of("workerRpcMillis", f.workerRequestTimeoutMillis,
                "brokerRpcMillis", f.brokerRequestTimeoutMillis, "executionLeaseMillis", f.executionLease.toMillis(),
                "bucketRenewBatchSize", f.bucketRenewBatchSize, "failover", f.failover));
        List<Throwable> captureFailures = new ArrayList<>();
        String taskId = original == null ? null : original.path("task").path("id").asText(null);
        try {
            details.put("databaseNowMillis", dbNow(f));
            if (run != null) {
                var snapshot = f.snapshot(run);
                TaskData selected = task(snapshot.run);
                taskId = selected.getId();
                details.put("currentRun", snapshot.run);
                details.put("currentTask", selected);
                details.put("attempts", snapshot.attempts);
                // The persisted expiry may have been renewed; retain the original grant separately.
                details.put("originalGrants", snapshot.attempts.stream().map(attempt -> Map.of(
                        "taskId", attempt.getTaskId(), "attemptNo", attempt.getAttemptNo(),
                        "fencingToken", attempt.getFencingToken().toString(),
                        "leaseDurationMillis", f.executionLease.toMillis(),
                        "leaseExpireAt", attempt.getDispatchedTime().plus(f.executionLease))).toList());
            }
            details.put("buckets", f.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
            details.put("brokers", f.jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id"));
            details.put("workerPresence", f.jdbc.queryForList("SELECT * FROM ast_worker_presence"));
            Integer audits = f.jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables "
                    + "WHERE table_schema=? AND table_name='test_bucket_activations'", Integer.class, f.schema);
            if (audits != null && audits == 1) {
                details.put("bucketActivations", f.jdbc.queryForList(
                        "SELECT * FROM test_bucket_activations ORDER BY bucket_id,epoch"));
            }
        } catch (Exception | AssertionError captureFailure) {
            captureFailures.add(captureFailure);
        }
        List<Map<String, Object>> workers = new ArrayList<>();
        for (var worker : f.workers) {
            Map<String, Object> facts = new LinkedHashMap<>();
            facts.put("workerId", worker.id);
            facts.put("pid", worker.process.pid());
            facts.put("alive", worker.process.isAlive());
            try {
                // Existing status includes per-Task business call counts and session/capacity facts.
                facts.put("status", f.control(worker, Map.of("command", "status")));
            } catch (Exception | AssertionError captureFailure) {
                captureFailures.add(captureFailure);
                facts.put("captureErrorType", captureFailure.getClass().getName());
            }
            workers.add(facts);
        }
        details.put("workers", workers);
        List<Map<String, Object>> frames = new ArrayList<>();
        List<Map<String, Object>> proxyFailures = new ArrayList<>();
        for (var worker : f.proxies.entrySet()) {
            for (var broker : worker.getValue().entrySet()) {
                List<FrameFaultProxy.Frame> observed = broker.getValue().snapshot();
                for (FrameFaultProxy.Frame frame : observed) {
                    JsonNode request = frame.getRequestPayload();
                    MessageType requestType = frame.getRequestType();
                    if (frame.getType() == MessageType.DISPATCH_ACK) {
                        // The proxy's existing requestPayload helper tracks Worker-origin reports only.
                        // Correlate Broker dispatch admission ACKs using the same connection/request identity.
                        for (FrameFaultProxy.Frame candidate : observed) {
                            if (candidate.getType() == MessageType.DISPATCH_TASK
                                    && candidate.getConnectionId() == frame.getConnectionId()
                                    && candidate.getRequestId() == frame.getRequestId()) {
                                request = candidate.getPayload();
                                requestType = candidate.getType();
                                break;
                            }
                        }
                    }
                    if (taskId != null && (taskId.equals(frame.getPayload().path("taskId").asText())
                            || (request != null && taskId.equals(request.path("taskId").asText())))) {
                        Map<String, Object> facts = new LinkedHashMap<>();
                        facts.put("workerId", worker.getKey());
                        facts.put("brokerId", broker.getKey());
                        facts.put("frame", frame);
                        facts.put("correlatedRequestType", requestType);
                        facts.put("correlatedRequestPayload", request);
                        frames.add(facts);
                    }
                }
                proxyFailures.add(Map.of("workerId", worker.getKey(), "brokerId", broker.getKey(),
                        "failureTypes", broker.getValue().failures().stream()
                                .map(failure -> failure.getClass().getName()).toList()));
            }
        }
        details.put("frames", frames);
        details.put("proxyFailures", proxyFailures);
        details.put("captureErrorTypes", captureFailures.stream().map(failure -> failure.getClass().getName()).toList());
        if (testFailure != null) {
            for (Throwable captureFailure : captureFailures) {
                testFailure.addSuppressed(captureFailure);
            }
        }
        Files.writeString(f.evidence.getParent().resolve("stable-broker-restart-diagnostics.json"), Json.write(details));
        if (testFailure == null && !captureFailures.isEmpty()) {
            AssertionError failure = new AssertionError("Stable restart diagnostic capture failed");
            captureFailures.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    private static Map<String, Object> retryGate(String gate, boolean ignoreInterrupt) {
        return new HashMap<>(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                "parameters", gate(gate, ignoreInterrupt)));
    }

    private static Map<String, Object> gate(String name, boolean ignoreInterrupt) {
        return Map.of("gate", name, "gateAttempt", 1, "ignoreInterrupt", ignoreInterrupt);
    }

    private static Map<String, Object> appoint(String worker) {
        return Map.of("loadBalanceType", "APPOINT", "workerId", worker);
    }

    private static Map<String, String> edge(String from, String to) {
        return Map.of("sourceNodeKey", from, "targetNodeKey", to);
    }

    private static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private static TaskData node(RunData run, String key) {
        return run.getJobs().stream().filter(job -> key.equals(job.getNodeKey())).findFirst().orElseThrow().getTasks().get(0);
    }

    private static TaskData current(ClusterFixture f, TaskData selected) {
        return f.store.runForTask(selected.getId()).getJobs().stream().flatMap(job -> job.getTasks().stream())
                .filter(t -> t.getId().equals(selected.getId())).findFirst().orElseThrow();
    }

    private static TaskData running(ClusterFixture f, String run) throws Exception {
        f.await(() -> "RUNNING".equals(task(f.store.getRun(run)).getStatus()), "Attempt must start");
        TaskData task = task(f.store.getRun(run));
        f.await(() -> f.calls(f.worker(task.getWorkerId()), task.getId()) == 1, "Real Handler records context");
        return task;
    }

    private static List<TaskAttempt> history(ClusterFixture f, TaskData task) {
        return new TaskAttemptRepository(f.jdbc.getDataSource()).listByTask(task.getId());
    }

    private static TaskAttempt attempt(ClusterFixture f, TaskData task, int no) {
        return new TaskAttemptRepository(f.jdbc.getDataSource()).find(task.getId(), no).orElseThrow();
    }

    private static List<AttemptStatus> statuses(ClusterFixture f, TaskData task) {
        return history(f, task).stream().map(TaskAttempt::getStatus).toList();
    }

    private static String owner(ClusterFixture f, String run) {
        return f.store.getRun(run).getBrokerId();
    }

    private static long dbNow(ClusterFixture f) {
        return f.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
    }

    private static void assertBeforeExpiryNoRetry(ClusterFixture f, TaskData task, TaskAttempt grant) {
        assertTrue(dbNow(f) < grant.getLeaseExpireAt().toEpochMilli(), "Observe before actual database lease expiry");
        assertEquals(1, history(f, task).size(), "Fault alone is not proof allowing immediate retry");
    }

    private static void assertRecovery(ClusterFixture f, TaskData task) {
        assertEquals(List.of(AttemptStatus.LOST, AttemptStatus.SUCCESS), statuses(f, task));
        assertEquals(task.getExecutionId(), current(f, task).getExecutionId());
        assertEquals(2, current(f, task).getCurrentAttemptNo());
        assertTrue(attempt(f, task, 2).getFencingToken() > attempt(f, task, 1).getFencingToken());
    }

    private static String businessSnapshot(ClusterFixture f, String run) {
        return businessSnapshot(f.store.getRun(run));
    }

    private static String businessSnapshot(RunData run) {
        JsonNode tree = Json.tree(run);
        for (JsonNode job : tree.path("jobs")) {
            for (JsonNode task : job.path("tasks")) {
                ((com.fasterxml.jackson.databind.node.ObjectNode) task).remove(List.of("version", "updatedTime"));
            }
        }
        return Json.write(tree);
    }

    private static void assertDuplicateUnchanged(ClusterFixture f, String run, TaskData task) throws Exception {
        String before = Json.write(f.store.getRun(run));
        String attempts = Json.write(history(f, task));
        JsonNode reply = f.control(f.worker(task.getWorkerId()), Map.of("command", "duplicate", "taskId", task.getId(),
                "rpcPort", f.workerPort(task.getWorkerId(), owner(f, run))));
        assertEquals("DUPLICATE", reply.path("disposition").asText());
        assertEquals(before, Json.write(f.store.getRun(run)), "Task, Job and Run must stay terminal and unchanged");
        assertEquals(attempts, Json.write(history(f, task)));
    }

    private static void assertStaleDoesNotChangeBusiness(ClusterFixture f, String run, TaskData old) throws Exception {
        var before = f.snapshot(run, old.getId());
        String oldHistory = Json.write(before.attempts.get(0));
        JsonNode ack = f.control(f.worker(old.getWorkerId()), Map.of("command", "fenced-report", "type", "TASK_SUCCESS",
                "taskId", old.getId(), "attemptNo", 1, "fencingToken", attempt(f, old, 1).getFencingToken().toString(),
                "rpcPort", f.workerPort(old.getWorkerId(), owner(f, run))));
        assertEquals("STALE_ATTEMPT", ack.path("rejectionCode").asText());
        var after = f.snapshot(run, old.getId());
        assertEquals(businessSnapshot(before.run), businessSnapshot(after.run));
        assertEquals(oldHistory, Json.write(after.attempts.get(0)));
        JsonNode beforeHistory = Json.tree(before.attempts);
        JsonNode afterHistory = Json.tree(after.attempts);
        for (JsonNode entry : beforeHistory) {
            ((com.fasterxml.jackson.databind.node.ObjectNode) entry).remove(List.of("leaseExpireAt", "leaseRenewSeq", "updatedTime"));
        }
        for (JsonNode entry : afterHistory) {
            ((com.fasterxml.jackson.databind.node.ObjectNode) entry).remove(List.of("leaseExpireAt", "leaseRenewSeq", "updatedTime"));
        }
        assertEquals(beforeHistory, afterHistory, "Stale result cannot mutate any Attempt business facts");
        DeliveryEvidence.zero(f, "stale_attempt_state_overwrites", old.getId(),
                beforeHistory.equals(afterHistory) && businessSnapshot(before.run).equals(businessSnapshot(after.run)) ? 0 : 1);
        TaskData beforeTask = before.run.getJobs().stream().flatMap(job -> job.getTasks().stream())
                .filter(t -> old.getId().equals(t.getId())).findFirst().orElseThrow();
        TaskData afterTask = after.run.getJobs().stream().flatMap(job -> job.getTasks().stream())
                .filter(t -> old.getId().equals(t.getId())).findFirst().orElseThrow();
        assertEquals(after.attempts.get(after.attempts.size() - 1).getLeaseRenewSeq()
                        - before.attempts.get(before.attempts.size() - 1).getLeaseRenewSeq(),
                afterTask.getVersion() - beforeTask.getVersion(), "Only legitimate concurrent renewal may change version");
    }
}
