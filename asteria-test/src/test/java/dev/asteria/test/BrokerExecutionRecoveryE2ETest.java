package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.JobData;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Recovery through actual Broker and Worker JVMs, MySQL transactions and Netty sessions.
 * A bounded eight-Bucket control batch gives the 64-Bucket fixture multiple refresh waves
 * per one-second renewal interval without making recovery speed a production guarantee.
 */
class BrokerExecutionRecoveryE2ETest {
    @Test
    void occurrenceClaimTransactionRollsBackOnCrashAndCreatesOneRunAfterTakeover() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(3), 8);
             JvmPause pauseA = JvmPause.attach(f.a.debugPort);
             JvmPause pauseB = JvmPause.attach(f.b.debugPort)) {
            pauseA.breakAtMethod("dev.asteria.storage.JdbcTaskStore", "createRunRecords");
            pauseB.breakAtMethod("dev.asteria.storage.JdbcTaskStore", "createRunRecords");
            String trigger = f.triggerOwned("A", Map.of("schedule", Map.of("type", "FIXED_RATE",
                    "intervalMillis", 60000, "initialDelayMillis", 4000)));
            CompletableFuture<String> enteredA = awaitBarrier(pauseA, "A", "createRunRecords");
            CompletableFuture<String> enteredB = awaitBarrier(pauseB, "B", "createRunRecords");
            String owner = (String) CompletableFuture.anyOf(enteredA, enteredB).get(20, TimeUnit.SECONDS);
            if (owner.equals("A")) {
                pauseB.close();
            } else {
                pauseA.close();
            }
            String occurrence = f.jdbc.queryForObject("SELECT o.id FROM ast_occurrences o JOIN ast_schedules s "
                    + "ON s.id=o.schedule_id WHERE s.trigger_id=?", String.class, trigger);
            int bucket = f.jdbc.queryForObject("SELECT bucket_id FROM ast_occurrences WHERE id=?", Integer.class, occurrence);
            BucketData old = f.buckets.getBucket(bucket);
            assertEquals(owner, old.getOwnerBrokerId());
            // READ_UNCOMMITTED observes the real in-flight transaction, never a fabricated committed CLAIMED row.
            try (var connection = f.jdbc.getDataSource().getConnection()) {
                connection.setTransactionIsolation(java.sql.Connection.TRANSACTION_READ_UNCOMMITTED);
                try (var statement = connection.prepareStatement(
                        "SELECT status,claim_epoch FROM ast_occurrences WHERE id=?")) {
                    statement.setString(1, occurrence);
                    try (var result = statement.executeQuery()) {
                        assertTrue(result.next());
                        assertEquals("CLAIMED", result.getString(1));
                        assertEquals(old.getEpoch(), result.getLong(2));
                    }
                }
            }
            assertEquals(0, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=?",
                    Integer.class, occurrence));
            kill(f.broker(owner));
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=? AND status='SUCCESS'",
                    Integer.class, occurrence) == 1, Duration.ofSeconds(45), "Rolled back claim must execute on new owner");
            int roots = f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=?",
                    Integer.class, occurrence);
            assertEquals(1, roots);
            DeliveryEvidence.zero(f, "duplicate_root_run_creation", occurrence, roots - 1);
            assertEquals("TRIGGERED", f.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?",
                    String.class, occurrence));
            f.evidence("uncommitted occurrence claim rolls back then creates a single Run", Map.of("occurrence", occurrence));
        }
    }

    @Test
    void committedRunBeforeDispatchAndHttpResponseIsResumedWithNoExtraLogicalTask() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(3), 8);
             JvmPause barrier = JvmPause.attach(f.a.debugPort)) {
            BrokerHaMetrics.installAudits(f.jdbc);
            String trigger = f.triggerOwned("A", Map.of());
            BucketData old = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            barrier.breakAtMethod("dev.asteria.broker.task.TaskService", "dispatch");
            CompletableFuture<?> response = fireAsynchronously(f, trigger);
            barrier.awaitMethod("dispatch", Duration.ofSeconds(15));
            String run = f.jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=?", String.class, trigger);
            TaskData ready = task(f.store.getRun(run));
            assertEquals("READY", ready.getStatus());
            assertEquals(0, ready.getCurrentAttemptNo());
            assertTrue(attempts(f, ready).isEmpty());
            long fault = DeliveryEvidence.now(f);
            kill(f.a);
            long confirmed = DeliveryEvidence.now(f);
            response.handle((value, failure) -> null).get(10, TimeUnit.SECONDS);
            awaitAdopted(f, run, old, "B");
            awaitSuccess(f, run);
            TaskData finished = task(f.store.getRun(run));
            assertEquals(ready.getId(), finished.getId());
            assertEquals(ready.getExecutionId(), finished.getExecutionId());
            assertEquals(1, finished.getCurrentAttemptNo());
            assertEquals(1, attempts(f, finished).size());
            assertEquals(1, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?", Integer.class, trigger));
            f.assertProcessResult(finished);
            DeliveryEvidence.broker(f, old, finished, fault, confirmed);
        }
    }

    @Test
    void dispatchedAttemptWithLostAckIsNotImmediatelyRedeliveredAfterOwnerCrash() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(25), 8)) {
            f.proxy("worker-A", "A").setDropPredicate(frame -> frame.getDirection() == FrameFaultProxy.Direction.WORKER_TO_BROKER
                    && frame.getType() == MessageType.DISPATCH_ACK);
            String trigger = f.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                    "parameters", Map.of("gate", "dispatch-no-ack", "ignoreInterrupt", true)));
            String run = f.fire(trigger);
            f.await(() -> f.calls(f.worker("worker-A"), task(f.store.getRun(run)).getId()) == 1,
                    "Actual DispatchTask must enter the Handler despite dropped dispatch ACK");
            TaskData first = task(f.store.getRun(run));
            TaskAttempt original = attempts(f, first).get(0);
            BucketData old = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            kill(f.a);
            awaitAdopted(f, run, old, "B");
            assertEquals("UNKNOWN", task(f.store.getRun(run)).getStatus());
            assertGrantUnchanged(original, attempts(f, first).get(0));
            assertEquals(1, f.calls(f.worker("worker-A"), first.getId()));
            assertEquals(1, attempts(f, first).size());
            f.release("dispatch-no-ack");
        }
    }

    @Test
    void ownerCrashAfterBusinessExitBeforeWorkerResultDoesNotRerouteOrInventSuccess() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(25), 8);
             JvmPause workerBarrier = JvmPause.attach(f.worker("worker-A").debugPort)) {
            String trigger = f.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                    "parameters", Map.of()));
            // Normal execution reports the Handler end timestamp directly to the five-argument overload.
            workerBarrier.breakAtMethod("dev.asteria.worker.TaskRunner", "reportFinal",
                    "(Ldev/asteria/remote/Connection;Ldev/asteria/protocol/MessageType;"
                            + "Ldev/asteria/protocol/payload/AttemptPayload;IJ)V");
            String run = f.fire(trigger);
            workerBarrier.awaitMethod("reportFinal", Duration.ofSeconds(10));
            TaskData first = task(f.store.getRun(run));
            assertEquals("RUNNING", task(f.store.getRun(run)).getStatus());
            assertTrue(f.proxy(first.getWorkerId(), "A").snapshot().stream().noneMatch(frame ->
                    frame.getType() == MessageType.TASK_SUCCESS && first.getId().equals(frame.getPayload().path("taskId").asText())));
            BucketData old = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            kill(f.a);
            awaitAdopted(f, run, old, "B");
            assertEquals("UNKNOWN", task(f.store.getRun(run)).getStatus());
            workerBarrier.resume();
            f.await(() -> "DEAD".equals(task(f.store.getRun(run)).getStatus()), Duration.ofSeconds(35),
                    "Missing result remains unknown until expiration; no retry allowance then means DEAD");
            assertEquals(List.of("LOST"), attempts(f, first).stream().map(attempt -> attempt.getStatus().name()).toList());
            assertTrue(f.proxy(first.getWorkerId(), "B").snapshot().stream().noneMatch(frame ->
                    frame.getType() == MessageType.TASK_SUCCESS && first.getId().equals(frame.getPayload().path("taskId").asText())));
            assertEquals(1, f.calls(f.worker("worker-A"), first.getId()));
        }
    }

    @Test
    void newOwnerRejectsOldEpochRenewalAndStartedButAcceptsTrustedUnexpiredSuccess() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(60), 8)) {
            String trigger = f.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                    "parameters", Map.of("gate", "trusted-result", "ignoreInterrupt", true)));
            String run = f.fire(trigger);
            TaskData first = running(f, run);
            TaskAttempt original = attempts(f, first).get(0);
            BucketData old = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            kill(f.a);
            awaitAdopted(f, run, old, "B");
            TaskAttempt adopted = attempts(f, first).get(0);
            assertGrantUnchanged(original, adopted);
            assertOriginalLeaseStillValid(f, run, first);
            assertTrue(f.proxy(first.getWorkerId(), "B").snapshot().stream().noneMatch(frame ->
                    first.getId().equals(frame.getPayload().path("taskId").asText())
                            && (frame.getType() == MessageType.LEASE_RENEW || frame.getType() == MessageType.TASK_SUCCESS)),
                    "Worker must keep using its original execution connection instead of automatically rerouting");
            JsonNode renewal = f.control(f.worker(first.getWorkerId()), Map.of("command", "renew", "taskId", first.getId(),
                    "jobId", first.getJobId(), "executionId", first.getExecutionId(), "attemptNo", 1,
                    "fencingToken", original.getFencingToken().toString(), "renewSeq", adopted.getLeaseRenewSeq() + 1,
                    "rpcPort", f.workerPort(first.getWorkerId(), "B")));
            f.evidence("explicit real Netty old epoch renewal ACK", renewal);
            assertEquals("REJECTED", renewal.path("disposition").asText(), renewal.toString());
            assertEquals("BROKER_FENCED", renewal.path("rejectionCode").asText(), renewal.toString());
            JsonNode started = report(f, first, "TASK_STARTED", "B");
            assertEquals("REJECTED", started.path("disposition").asText());
            assertEquals("BROKER_FENCED", started.path("rejectionCode").asText(), started.toString());
            assertGrantUnchanged(original, attempts(f, first).get(0));
            assertOriginalLeaseStillValid(f, run, first);
            JsonNode success = report(f, first, "TASK_SUCCESS", "B");
            if (!"APPLIED".equals(success.path("disposition").asText())) {
                recoveryEvidence(f, old.getId(), run);
            }
            assertEquals("APPLIED", success.path("disposition").asText(), success.toString());
            assertEquals("SUCCESS", f.store.getRun(run).getStatus());
            assertEquals(1, attempts(f, first).size());
            assertEquals(first.getExecutionId(), task(f.store.getRun(run)).getExecutionId());
            f.release("trusted-result");
            f.evidence("old authorization cannot renew or START but trusted live result can terminate", Map.of("run", run));
        }
    }

    @Test
    void broadcastKeepsSuccessfulTargetsAndRetriesOnlyOriginalUnfinishedTarget() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true, 3000, 3000, Duration.ofSeconds(3), 2, true, 8)) {
            String trigger = f.triggerOwned("A", Map.of("executionMode", "BROADCAST",
                    "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 500),
                    "parameters", Map.of("gate", "broadcast-owner-crash", "gateWorker", "worker-A",
                            "gateAttempt", 1, "ignoreInterrupt", true)));
            String run = f.fire(trigger);
            int bucket = f.buckets.bucketFor(trigger);
            try {
                f.await(() -> broadcastCrashReady(f, run), Duration.ofSeconds(20),
                        "Original Broadcast Attempt 1 must enter its Handler while the other two targets succeed");
                List<TaskData> snapshot = f.store.getRun(run).getJobs().get(0).getTasks();
                TaskData incomplete = snapshot.stream().filter(task -> "worker-A".equals(task.getTargetWorkerId()))
                        .findFirst().orElseThrow();
                broadcastEvidence(f, run, bucket, "before owner crash");
                assertTrue(broadcastCrashReady(f, run), "Crash must occur with the original three Attempts intact");
                BucketData old = f.buckets.getBucket(bucket);
                kill(f.a);
                awaitAdopted(f, run, old, "B");
                f.await(() -> "LOST".equals(attempts(f, incomplete).get(0).getStatus().name()), "Unfinished target lease must expire");
                f.release("broadcast-owner-crash");
                awaitSuccess(f, run);
                List<TaskData> recovered = f.store.getRun(run).getJobs().get(0).getTasks();
                assertEquals(snapshot.stream().map(TaskData::getId).sorted().toList(), recovered.stream().map(TaskData::getId).sorted().toList());
                for (TaskData target : recovered) {
                    TaskData before = snapshot.stream().filter(task -> task.getId().equals(target.getId())).findFirst().orElseThrow();
                    assertEquals(before.getExecutionId(), target.getExecutionId());
                    assertEquals(before.getTargetWorkerId(), target.getTargetWorkerId());
                    assertEquals("SUCCESS".equals(before.getStatus()) ? List.of("SUCCESS") : List.of("LOST", "SUCCESS"),
                            attempts(f, target).stream().map(attempt -> attempt.getStatus().name()).toList());
                    assertEquals("SUCCESS".equals(before.getStatus()) ? 1 : 2, f.calls(f.worker(target.getWorkerId()), target.getId()));
                    f.assertProcessResult(target);
                }
                broadcastEvidence(f, run, bucket, "after recovery assertions");
            } catch (Exception | AssertionError failure) {
                try {
                    broadcastEvidence(f, run, bucket, "failure before fixture cleanup");
                } catch (Exception | AssertionError diagnosticFailure) {
                    failure.addSuppressed(diagnosticFailure);
                }
                throw failure;
            }
        }
    }

    private static boolean broadcastCrashReady(ClusterFixture f, String run) throws Exception {
        List<TaskData> targets = f.store.getRun(run).getJobs().get(0).getTasks();
        if (targets.size() != 3 || !targets.stream().map(TaskData::getTargetWorkerId).sorted().toList()
                .equals(List.of("worker-A", "worker-B", "worker-C"))) {
            return false;
        }
        for (TaskData target : targets) {
            String expected = "worker-A".equals(target.getTargetWorkerId()) ? "RUNNING" : "SUCCESS";
            List<TaskAttempt> history = attempts(f, target);
            if (!expected.equals(target.getStatus()) || !target.getTargetWorkerId().equals(target.getWorkerId())
                    || target.getCurrentAttemptNo() != 1 || history.size() != 1
                    || history.get(0).getAttemptNo() != 1 || !expected.equals(history.get(0).getStatus().name())
                    || f.calls(f.worker(target.getWorkerId()), target.getId()) != 1) {
                return false;
            }
        }
        TaskData incomplete = targets.stream().filter(target -> "worker-A".equals(target.getTargetWorkerId()))
                .findFirst().orElseThrow();
        JsonNode status = f.control(f.worker("worker-A"), Map.of("command", "status"));
        // Calls increment inside the real Handler; Attempt 1's configured gate is still unreleased.
        return status.path("active").asInt() == 1 && f.proxy("worker-A", "A").snapshot().stream()
                .anyMatch(frame -> frame.getType() == MessageType.REPORT_ACK
                        && frame.getRequestType() == MessageType.TASK_STARTED && !frame.isDropped()
                        && frame.getRequestPayload() != null
                        && incomplete.getId().equals(frame.getRequestPayload().path("taskId").asText())
                        && incomplete.getExecutionId().equals(frame.getRequestPayload().path("executionId").asText())
                        && frame.getRequestPayload().path("attemptNo").asInt() == 1
                        && "APPLIED".equals(frame.getPayload().path("disposition").asText()));
    }

    private static void broadcastEvidence(ClusterFixture f, String run, int bucket, String phase) throws Exception {
        f.evidence("broadcast crash boundary", Map.of("runId", run, "phase", phase));
        recoveryEvidence(f, bucket, run);
        List<Map<String, Object>> workers = new ArrayList<>();
        List<Map<String, Object>> frames = new ArrayList<>();
        List<Throwable> diagnosticFailures = new ArrayList<>();
        for (ClusterFixture.Child worker : f.workers) {
            try {
                workers.add(Map.of("workerId", worker.id, "status", f.control(worker, Map.of("command", "status"))));
            } catch (Exception | AssertionError failure) {
                diagnosticFailures.add(failure);
                workers.add(Map.of("workerId", worker.id, "captureFailure", failure.getClass().getName()));
            }
        }
        for (var worker : f.proxies.entrySet()) {
            for (var broker : worker.getValue().entrySet()) {
                frames.add(Map.of("workerId", worker.getKey(), "brokerId", broker.getKey(),
                        "frames", broker.getValue().snapshot()));
            }
        }
        f.evidence("broadcast Worker calls and correlated Netty frames", Map.of("runId", run,
                "phase", phase, "workers", workers, "proxies", frames));
        if (!diagnosticFailures.isEmpty()) {
            var failure = new AssertionError("Broadcast Worker diagnostics incomplete for Run " + run);
            diagnosticFailures.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    @Test
    void retryWaitKeepsOriginalDueTimeAndDoesNotAllocateUntilDueAfterTakeover() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(3), 8)) {
            String trigger = f.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                    "parameters", Map.of("failFirst", 1), "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 45000)));
            String run = f.fire(trigger);
            f.await(() -> "RETRY_WAIT".equals(task(f.store.getRun(run)).getStatus()), "Failure must persist its retry deadline");
            TaskData waiting = task(f.store.getRun(run));
            BucketData old = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            recoveryEvidence(f, old.getId(), run);
            kill(f.a);
            awaitAdopted(f, run, old, "B");
            TaskData adopted = task(f.store.getRun(run));
            assertEquals("RETRY_WAIT", adopted.getStatus());
            assertEquals(waiting.getNextRetryAt(), adopted.getNextRetryAt());
            assertEquals(1, adopted.getCurrentAttemptNo());
            assertEquals(1, attempts(f, adopted).size());
            long dbNow = f.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
            f.evidence("retry deadline remains in the future after adoption", Map.of("run", run,
                    "dbNow", dbNow, "nextRetryAt", waiting.getNextRetryAt().toEpochMilli()));
            recoveryEvidence(f, old.getId(), run);
            assertTrue(waiting.getNextRetryAt().toEpochMilli() > dbNow,
                    "The retry deadline must remain in the future to observe the no-early-allocation barrier");
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), Duration.ofSeconds(60),
                    "Recovered Run must finish after the original persisted retry deadline");
            TaskData finished = task(f.store.getRun(run));
            assertEquals(waiting.getExecutionId(), finished.getExecutionId());
            assertEquals(List.of("FAILED", "SUCCESS"), attempts(f, finished).stream().map(attempt -> attempt.getStatus().name()).toList());
            assertFalse(attempts(f, finished).get(1).getDispatchedTime().isBefore(waiting.getNextRetryAt()));
            recoveryEvidence(f, old.getId(), run);
        }
    }

    @Test
    void fixedDelayFeedbackAcrossDifferentOwnersCreatesOneNextOccurrenceAfterRecovery() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(3), 8)) {
            String selectedRun = null;
            String selectedGate = null;
            String selectedSchedule = null;
            for (int candidate = 0; candidate < 16 && selectedRun == null; candidate++) {
                String gate = "fixed-delay-owner-" + candidate;
                String trigger = f.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                        "schedule", Map.of("type", "FIXED_DELAY", "intervalMillis", 60000),
                        "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                        "parameters", Map.of("gate", gate, "gateAttempt", 1, "ignoreInterrupt", true)));
                f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?",
                        Integer.class, trigger) == 1, "Fixed-delay first Occurrence must create its Run");
                String run = f.jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=?", String.class, trigger);
                running(f, run);
                String schedule = f.jdbc.queryForObject("SELECT schedule_id FROM ast_occurrences WHERE id=?",
                        String.class, f.store.getRun(run).getOccurrenceId());
                int scheduleBucket = f.jdbc.queryForObject("SELECT bucket_id FROM ast_schedules WHERE id=?", Integer.class, schedule);
                if (!f.store.getRun(run).getBrokerId().equals(f.buckets.getBucket(scheduleBucket).getOwnerBrokerId())) {
                    selectedRun = run;
                    selectedGate = gate;
                    selectedSchedule = schedule;
                } else {
                    f.disable(trigger);
                    f.release(gate);
                    awaitSuccess(f, run);
                }
            }
            assertNotNull(selectedRun, "Fixture must exercise separate Schedule and execution Bucket owners");
            String run = selectedRun;
            String schedule = selectedSchedule;
            TaskData first = task(f.store.getRun(run));
            BucketData old = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            String successor = old.getOwnerBrokerId().equals("A") ? "B" : "A";
            kill(f.broker(old.getOwnerBrokerId()));
            awaitAdopted(f, run, old, successor);
            f.await(() -> "LOST".equals(attempts(f, first).get(0).getStatus().name()), "Expired original Attempt must become LOST");
            f.release(selectedGate);
            awaitSuccess(f, run);
            f.await(() -> Boolean.TRUE.equals(f.jdbc.queryForObject("SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?",
                    Boolean.class, run)), "Schedule owner must consume the adopted Run's completion fact");
            long completed = f.jdbc.queryForObject("SELECT feedback_completed_at_ms FROM ast_runs WHERE id=?", Long.class, run);
            assertEquals(1, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? AND fire_time_ms=?",
                    Integer.class, schedule, completed + 60000));
            assertEquals(2, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=?", Integer.class, schedule));
            JsonNode stale = report(f, first, "TASK_SUCCESS", successor);
            assertEquals("REJECTED", stale.path("disposition").asText());
            assertEquals(2, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=?", Integer.class, schedule));
            assertEquals(completed, f.jdbc.queryForObject("SELECT feedback_completed_at_ms FROM ast_runs WHERE id=?", Long.class, run));
            f.evidence("cross-owner fixed-delay feedback creates one next Occurrence despite stale result", Map.of("run", run, "schedule", schedule));
        }
    }

    @ParameterizedTest(name = "Schedule owner crash with consumed={0}")
    @ValueSource(booleans = {false, true})
    void scheduleOwnerCrashPreservesPendingAndCompletedFixedDelayFeedback(boolean consumedBeforeCrash) throws Exception {
        long intervalMillis = 600000;
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(30), 8)) {
            String selectedRun = null;
            String selectedGate = null;
            String selectedSchedule = null;
            for (int candidate = 0; candidate < 16 && selectedRun == null; candidate++) {
                String gate = "schedule-owner-feedback-" + candidate;
                String trigger = f.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                        "schedule", Map.of("type", "FIXED_DELAY", "intervalMillis", intervalMillis),
                        "parameters", Map.of("gate", gate)));
                f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?",
                        Integer.class, trigger) == 1, "Fixed-delay first Occurrence must create its gated Run");
                String run = f.jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=?", String.class, trigger);
                running(f, run);
                String schedule = f.jdbc.queryForObject("SELECT schedule_id FROM ast_occurrences WHERE id=?",
                        String.class, f.store.getRun(run).getOccurrenceId());
                int scheduleBucket = f.jdbc.queryForObject("SELECT bucket_id FROM ast_schedules WHERE id=?",
                        Integer.class, schedule);
                if (!f.store.getRun(run).getBrokerId().equals(f.buckets.getBucket(scheduleBucket).getOwnerBrokerId())) {
                    selectedRun = run;
                    selectedGate = gate;
                    selectedSchedule = schedule;
                } else {
                    f.disable(trigger);
                    f.release(gate);
                    awaitSuccess(f, run);
                    f.await(() -> Boolean.TRUE.equals(f.jdbc.queryForObject(
                            "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run)),
                            "Discarded candidate feedback must be consumed before arming the selected fact barrier");
                }
            }
            assertNotNull(selectedRun, "Fixture must prove distinct Run and Schedule Bucket owners in MySQL");
            String run = selectedRun;
            String schedule = selectedSchedule;
            String gate = selectedGate;
            RunData runningRun = f.store.getRun(run);
            TaskData originalTask = task(runningRun);
            BucketData runBucket = f.buckets.getBucket(runningRun.getBucketId());
            int scheduleBucketId = f.jdbc.queryForObject("SELECT bucket_id FROM ast_schedules WHERE id=?",
                    Integer.class, schedule);
            BucketData scheduleBucket = f.buckets.getBucket(scheduleBucketId);
            String survivor = runBucket.getOwnerBrokerId();
            ClusterFixture.Child runOwner = f.broker(survivor);
            ClusterFixture.Child scheduleOwner = f.broker(scheduleBucket.getOwnerBrokerId());
            assertNotEquals(runBucket.getId(), scheduleBucketId);
            assertEquals(runningRun.getBrokerId(), survivor);
            assertNotEquals(survivor, scheduleOwner.id);
            assertTrue(runOwner.process.isAlive());
            f.evidence("distinct live Run and Schedule owners before Schedule-only crash", Map.of(
                    "run", run, "schedule", schedule, "runBucket", runBucket.getId(),
                    "runOwner", survivor, "scheduleBucket", scheduleBucketId,
                    "scheduleOwner", scheduleOwner.id, "consumedBeforeCrash", consumedBeforeCrash));

            long firstCompletedAt;
            List<Map<String, Object>> occurrencesBeforeCrash;
            Map<String, Object> executionBeforeCrash;
            try (JvmPause pendingConsumer = consumedBeforeCrash ? null : JvmPause.attach(scheduleOwner.debugPort)) {
                if (pendingConsumer != null) {
                    pendingConsumer.breakAtMethod("dev.asteria.storage.JdbcTaskStore", "consumeFeedback");
                }
                f.release(gate);
                if (pendingConsumer != null) {
                    pendingConsumer.awaitMethod("consumeFeedback", Duration.ofSeconds(15));
                }
                awaitSuccess(f, run);
                if (consumedBeforeCrash) {
                    f.await(() -> Boolean.TRUE.equals(f.jdbc.queryForObject(
                            "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run)),
                            "Original Schedule owner must commit the first completion fact before its crash");
                }
                firstCompletedAt = f.jdbc.queryForObject("SELECT feedback_completed_at_ms FROM ast_runs WHERE id=?",
                        Long.class, run);
                assertEquals(consumedBeforeCrash, f.jdbc.queryForObject(
                        "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run));
                occurrencesBeforeCrash = fixedDelayOccurrences(f, schedule);
                assertEquals(consumedBeforeCrash ? 2 : 1, occurrencesBeforeCrash.size());
                if (consumedBeforeCrash) {
                    assertEquals(firstCompletedAt + intervalMillis, f.jdbc.queryForObject(
                            "SELECT next_fire_time_ms FROM ast_schedules WHERE id=?", Long.class, schedule));
                }
                executionBeforeCrash = completedExecutionSnapshot(f, run);
                assertEquals("SUCCESS", task(f.store.getRun(run)).getStatus());
                assertEquals(List.of("SUCCESS"), attempts(f, originalTask).stream()
                        .map(attempt -> attempt.getStatus().name()).toList());
                recoveryEvidence(f, scheduleBucketId, run);
                kill(scheduleOwner);
            }
            // Closing the debugger after the real process exit cannot release a pending consumer to commit.
            assertTrue(runOwner.process.isAlive(), "Only the distinct Schedule owner may be killed");
            try {
                f.await(() -> {
                    assertTrue(runOwner.process.isAlive(), "Original Run owner must remain alive through takeover");
                    BucketData current = f.buckets.getBucket(scheduleBucketId);
                    return survivor.equals(current.getOwnerBrokerId()) && "ACTIVE".equals(current.getState())
                            && current.getEpoch() == scheduleBucket.getEpoch() + 1;
                }, Duration.ofSeconds(45), "Live Run owner must acquire and activate the failed Schedule owner's Bucket");
                f.await(() -> Boolean.TRUE.equals(f.jdbc.queryForObject(
                        "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run)),
                        "New Schedule owner must consume the original first completion fact");
                awaitCompletedFeedbackConsumerPass(f, runOwner);
                assertTrue(runOwner.process.isAlive());
                BucketData retainedRunBucket = f.buckets.getBucket(runBucket.getId());
                assertEquals(runBucket.getOwnerBrokerId(), retainedRunBucket.getOwnerBrokerId());
                assertEquals(runBucket.getOwnerInstanceId(), retainedRunBucket.getOwnerInstanceId());
                assertEquals(runBucket.getEpoch(), retainedRunBucket.getEpoch());
                assertEquals(firstCompletedAt, f.jdbc.queryForObject(
                        "SELECT feedback_completed_at_ms FROM ast_runs WHERE id=?", Long.class, run));
                assertEquals(Boolean.TRUE, f.jdbc.queryForObject(
                        "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run));
                assertEquals(firstCompletedAt + intervalMillis, f.jdbc.queryForObject(
                        "SELECT next_fire_time_ms FROM ast_schedules WHERE id=?", Long.class, schedule));
                long dbNow = f.jdbc.queryForObject(
                        "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
                BucketData recoveredScheduleBucket = f.buckets.getBucket(scheduleBucketId);
                assertEquals(survivor, recoveredScheduleBucket.getOwnerBrokerId());
                assertEquals(runBucket.getOwnerInstanceId(), recoveredScheduleBucket.getOwnerInstanceId());
                assertEquals(scheduleBucket.getEpoch() + 1, recoveredScheduleBucket.getEpoch());
                assertEquals("ACTIVE", recoveredScheduleBucket.getState());
                assertTrue(recoveredScheduleBucket.getLeaseExpireAt().toEpochMilli() > dbNow,
                        "Feedback recovery must retain a valid new Schedule Bucket grant");
                assertTrue(firstCompletedAt + intervalMillis > dbNow,
                        "The long fixed-delay deadline must remain future throughout the duplicate-feedback observation");
                List<Map<String, Object>> occurrencesAfterRecovery = fixedDelayOccurrences(f, schedule);
                assertEquals(2, occurrencesAfterRecovery.size());
                assertEquals(1, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences "
                                + "WHERE schedule_id=? AND fire_time_ms=?", Integer.class,
                        schedule, firstCompletedAt + intervalMillis));
                if (consumedBeforeCrash) {
                    assertEquals(occurrencesBeforeCrash, occurrencesAfterRecovery,
                            "A completed fact must preserve both exact Occurrence IDs and their times after takeover and another scan");
                } else {
                    assertTrue(occurrencesAfterRecovery.containsAll(occurrencesBeforeCrash),
                            "Consuming pending feedback must retain the original Occurrence");
                }
                assertEquals(executionBeforeCrash, completedExecutionSnapshot(f, run),
                        "Schedule ownership recovery must preserve Run, Job, Task and full immutable Attempt history");
                TaskData retainedTask = task(f.store.getRun(run));
                assertEquals(originalTask.getId(), retainedTask.getId());
                assertEquals(originalTask.getExecutionId(), retainedTask.getExecutionId());
                assertEquals(originalTask.getCurrentAttemptNo(), retainedTask.getCurrentAttemptNo());
                f.assertProcessResult(retainedTask);
                recoveryEvidence(f, scheduleBucketId, run);
                f.evidence("Schedule-only crash preserves first completion and exactly one next fixed-delay Occurrence",
                        Map.of("run", run, "schedule", schedule, "consumedBeforeCrash", consumedBeforeCrash,
                                "firstCompletedAt", firstCompletedAt, "dbNow", dbNow,
                                "occurrences", occurrencesAfterRecovery));
            } catch (AssertionError failure) {
                recoveryEvidence(f, scheduleBucketId, run);
                throw failure;
            }
        }
    }

    private static List<Map<String, Object>> fixedDelayOccurrences(ClusterFixture f, String schedule) {
        return f.jdbc.queryForList("SELECT id,schedule_id,fire_time_ms,status,claim_epoch "
                + "FROM ast_occurrences WHERE schedule_id=? ORDER BY fire_time_ms,id", schedule);
    }

    private static Map<String, Object> completedExecutionSnapshot(ClusterFixture f, String run) {
        Map<String, Object> runSnapshot = new java.util.LinkedHashMap<>(
                f.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run));
        runSnapshot.remove("schedule_feedback_consumed");
        return Map.of("run", runSnapshot,
                "jobs", f.jdbc.queryForList("SELECT * FROM ast_jobs WHERE run_id=? ORDER BY id", run),
                "tasks", f.jdbc.queryForList("SELECT t.* FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                        + "WHERE j.run_id=? ORDER BY t.id", run),
                "attempts", f.jdbc.queryForList("SELECT a.* FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id "
                        + "JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id=? ORDER BY a.task_id,a.attempt_no", run));
    }

    private static void awaitCompletedFeedbackConsumerPass(ClusterFixture f, ClusterFixture.Child owner) throws Exception {
        // The same breakpoint resumes the first entry and stops the next scan-thread cycle.
        try (JvmPause consumer = JvmPause.attach(owner.debugPort)) {
            consumer.breakAtMethod("dev.asteria.storage.JdbcTaskStore", "consumeScheduleFeedback");
            consumer.awaitNextMethodCycle("consumeScheduleFeedback", Duration.ofSeconds(10));
            assertTrue(owner.process.isAlive());
        }
        f.evidence("successor completed a feedback consumer pass after Schedule Bucket activation",
                Map.of("broker", owner.id));
    }

    @Test
    void failedOwnerRunningAttemptIsAdoptedThenRecoveredWithoutChangingExecutionIdentity() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(3), 8)) {
            String trigger = f.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                    "parameters", Map.of("gate", "running-before-crash", "gateAttempt", 1, "ignoreInterrupt", true),
                    "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200)));
            String run = f.fire(trigger);
            TaskData first = running(f, run);
            TaskAttempt original = attempts(f, first).get(0);
            BucketData old = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            kill(f.a);
            awaitAdopted(f, run, old, "B");
            f.await(() -> "LOST".equals(attempts(f, first).get(0).getStatus().name()),
                    "Original lease must expire before retrying unknown execution");
            f.release("running-before-crash");
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), Duration.ofSeconds(35),
                    "Adopted unknown work must become LOST only after its original lease expires, then retry");
            TaskData result = task(f.store.getRun(run));
            List<TaskAttempt> history = attempts(f, result);
            assertEquals(first.getId(), result.getId());
            assertEquals(first.getExecutionId(), result.getExecutionId());
            assertEquals(2, result.getCurrentAttemptNo());
            assertEquals(2, history.size());
            assertEquals("LOST", history.get(0).getStatus().name());
            assertEquals(original.getFencingToken(), history.get(0).getFencingToken());
            assertEquals(original.getDispatchedTime(), history.get(0).getDispatchedTime());
            assertEquals("SUCCESS", history.get(1).getStatus().name());
            assertTrue(history.get(1).getFencingToken().compareTo(original.getFencingToken()) > 0);
            f.assertProcessResult(result);
            f.evidence("P4-M4 foreign running adoption and lease recovery", Map.of("run", run,
                    "executionId", first.getExecutionId(), "oldEpoch", old.getEpoch(),
                    "newEpoch", f.buckets.getBucket(old.getId()).getEpoch()));
        }
    }

    @Test
    void newOwnerCrashBetweenBoundedRunAdoptionBatchesResumesAtNextEpoch() throws Exception {
        try (ClusterFixture f = ClusterFixture.boundedRunAdoption();
             JvmPause recoveringB = JvmPause.attach(f.b.debugPort);
             JvmPause holdC = JvmPause.attach(f.c.debugPort)) {
            String trigger = f.triggerOwned("A", Map.of("executionMode", "BROADCAST",
                    "parameters", Map.of("gate", "bounded-adoption", "ignoreInterrupt", true)));
            String firstRun = f.fire(trigger);
            String secondRun = f.fire(trigger);
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id "
                    + "JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id IN (?,?)", Integer.class, firstRun, secondRun) == 6,
                    "Both broadcast Runs must persist their concrete attempts before the crash");
            BucketData original = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            holdC.holdMethod("dev.asteria.storage.JdbcBucketOwnershipRepository", "tryFailover");
            recoveringB.breakAtMethod("dev.asteria.storage.JdbcTaskStore", "recoverOwnedBucket");
            kill(f.a);
            recoveringB.awaitNextBucketBatch("recoverOwnedBucket", Duration.ofSeconds(40), 0, original.getId());
            assertEquals(1, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE id IN (?,?) AND broker_id='B'",
                    Integer.class, firstRun, secondRun));
            assertEquals(1, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE id IN (?,?) AND broker_id='A'",
                    Integer.class, firstRun, secondRun));
            BucketData partial = f.buckets.getBucket(original.getId());
            assertEquals("RECOVERING", partial.getState());
            assertEquals(original.getEpoch() + 1, partial.getEpoch());
            recoveryEvidence(f, original.getId(), firstRun);
            recoveryEvidence(f, original.getId(), secondRun);
            kill(f.b);
            holdC.close();
            f.release("bounded-adoption");
            try {
                f.await(() -> {
                    BucketData current = f.buckets.getBucket(original.getId());
                    return "C".equals(current.getOwnerBrokerId()) && "ACTIVE".equals(current.getState())
                            && current.getEpoch() == original.getEpoch() + 2
                            && "C".equals(f.store.getRun(firstRun).getBrokerId())
                            && "C".equals(f.store.getRun(secondRun).getBrokerId());
                }, Duration.ofSeconds(45), "Third Broker must finish both the adopted and untouched bounded batches");
            } catch (AssertionError failure) {
                recoveryEvidence(f, original.getId(), firstRun);
                recoveryEvidence(f, original.getId(), secondRun);
                throw failure;
            }
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                    + "WHERE j.run_id IN (?,?) AND t.status='DEAD'", Integer.class, firstRun, secondRun) == 6,
                    "No retry allowance means all six expired attempts become DEAD");
            assertEquals(6, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id "
                    + "JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id IN (?,?)", Integer.class, firstRun, secondRun));
            recoveryEvidence(f, original.getId(), firstRun);
            recoveryEvidence(f, original.getId(), secondRun);
            f.evidence("secondary claimant crash between committed one-Run adoption batches", Map.of("first", firstRun, "second", secondRun));
        }
    }

    @Test
    void dagMergeBeforeCommitRollsBackAndReleasesOneSuccessorAfterRecovery() throws Exception {
        dagMergeCrash(false);
    }

    @Test
    void dagMergeAfterCommitRetainsItsSingleReadySuccessorAfterRecovery() throws Exception {
        dagMergeCrash(true);
    }

    private static void dagMergeCrash(boolean committed) throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(3), 8);
             JvmPause barrier = JvmPause.attach(f.a.debugPort)) {
            String flow = f.json(f.a, "POST", "/workflows", Map.of("name", "takeover-merge")).path("id").asText();
            List<Map<String, Object>> nodes = new ArrayList<>();
            nodes.add(Map.of("nodeKey", "start", "type", "START"));
            for (String node : List.of("a", "b", "merge")) {
                nodes.add(Map.of("nodeKey", node, "type", "EXECUTOR", "executor", Map.of(
                        "applicationName", "phase1-e2e", "executorName", "execute",
                        "dispatch", appoint(node.equals("a") ? "worker-A" : node.equals("b") ? "worker-B" : "worker-C"),
                        "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                        "parameters", node.equals("merge") ? Map.of() : Map.of("gate", "merge-" + node,
                                "gateAttempt", 1, "ignoreInterrupt", true))));
            }
            nodes.add(Map.of("nodeKey", "end", "type", "END"));
            f.json(f.a, "PUT", "/workflows/" + flow + "/draft", Map.of("nodes", nodes, "edges", List.of(
                    edge("start", "a"), edge("start", "b"), edge("a", "merge"), edge("b", "merge"), edge("merge", "end"))));
            f.json(f.a, "POST", "/workflows/" + flow + "/publish", null);
            String trigger = f.triggerOwned("A", Map.of("targetType", "WORKFLOW", "workflowId", flow, "workflowRevision", 1));
            String run = f.fire(trigger);
            f.await(() -> "RUNNING".equals(nodeTask(f, run, "a").getStatus())
                    && "RUNNING".equals(nodeTask(f, run, "b").getStatus()), "Both merge predecessors must start");
            f.release("merge-a");
            f.await(() -> "SUCCESS".equals(nodeTask(f, run, "a").getStatus()), "First predecessor must commit before barrier");
            BucketData old = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            barrier.breakAtMethod(committed ? "dev.asteria.broker.task.TaskService" : "dev.asteria.storage.JdbcTaskStore",
                    committed ? "dispatch" : "insertNodeTask");
            f.release("merge-b");
            barrier.awaitMethod(committed ? "dispatch" : "insertNodeTask", Duration.ofSeconds(15));
            JobData merge = nodeJob(f, run, "merge");
            assertEquals(committed ? "READY" : "WAITING", merge.getStatus());
            assertEquals(committed ? 1 : 0, merge.getTasks().size());
            assertEquals(committed ? "SUCCESS" : "RUNNING", nodeTask(f, run, "b").getStatus());
            String successor = committed ? merge.getTasks().get(0).getId() : null;
            kill(f.a);
            awaitAdopted(f, run, old, "B");
            awaitSuccess(f, run);
            JobData finished = nodeJob(f, run, "merge");
            assertEquals(1, finished.getTasks().size());
            if (committed) {
                assertEquals(successor, finished.getTasks().get(0).getId());
            }
            assertEquals(1, attempts(f, finished.getTasks().get(0)).size());
            assertEquals(1, attempts(f, nodeTask(f, run, "a")).size());
            assertEquals(committed ? List.of("SUCCESS") : List.of("LOST", "SUCCESS"),
                    attempts(f, nodeTask(f, run, "b")).stream().map(attempt -> attempt.getStatus().name()).toList());
            f.assertProcessResult(finished.getTasks().get(0));
            f.evidence("DAG merge crash " + (committed ? "after COMMIT" : "before COMMIT"), Map.of("run", run));
        }
    }

    private static JobData nodeJob(ClusterFixture f, String run, String node) {
        return f.store.getRun(run).getJobs().stream().filter(job -> node.equals(job.getNodeKey())).findFirst().orElseThrow();
    }

    private static TaskData nodeTask(ClusterFixture f, String run, String node) {
        return nodeJob(f, run, node).getTasks().get(0);
    }

    private static Map<String, String> edge(String from, String to) {
        return Map.of("sourceNodeKey", from, "targetNodeKey", to);
    }

    private static CompletableFuture<?> fireAsynchronously(ClusterFixture f, String trigger) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return f.fire(trigger);
            } catch (Exception failure) {
                throw new java.util.concurrent.CompletionException(failure);
            }
        });
    }

    private static CompletableFuture<String> awaitBarrier(JvmPause barrier, String broker, String method) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                barrier.awaitMethod(method, Duration.ofSeconds(18));
                return broker;
            } catch (Exception failure) {
                throw new java.util.concurrent.CompletionException(failure);
            }
        });
    }

    private static void awaitSuccess(ClusterFixture f, String run) throws Exception {
        f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), Duration.ofSeconds(35), "Recovered Run must finish successfully");
    }

    private static JsonNode report(ClusterFixture f, TaskData task, String type, String broker) throws Exception {
        JsonNode response = f.control(f.worker(task.getWorkerId()), Map.of("command", "fenced-report", "type", type,
                "taskId", task.getId(), "attemptNo", task.getCurrentAttemptNo(),
                "fencingToken", Long.toString(task.getLastFencingToken()), "rpcPort", f.workerPort(task.getWorkerId(), broker)));
        f.evidence("explicit real Netty attempt report ACK", Map.of("taskId", task.getId(),
                "type", type, "broker", broker, "response", response));
        return response;
    }

    private static void assertOriginalLeaseStillValid(ClusterFixture f, String run, TaskData task) throws Exception {
        Map<String, Object> grant = f.jdbc.queryForMap("SELECT a.*,t.status AS task_status,"
                + "t.last_fencing_token,t.current_attempt_no,"
                + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AS db_now_ms "
                + "FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id WHERE a.task_id=? AND a.attempt_no=?",
                task.getId(), task.getCurrentAttemptNo());
        f.evidence("trusted result precondition against database time", grant);
        long dbNow = ((Number) grant.get("db_now_ms")).longValue();
        long leaseExpiry = ((Number) grant.get("lease_expire_at_ms")).longValue();
        if (leaseExpiry <= dbNow) {
            recoveryEvidence(f, f.store.getRun(run).getBucketId(), run);
        }
        assertTrue(leaseExpiry > dbNow, () -> "Trusted result requires an unexpired original execution lease: " + grant);
    }

    private static void assertGrantUnchanged(TaskAttempt original, TaskAttempt adopted) {
        assertEquals(original.getId(), adopted.getId());
        assertEquals(original.getFencingToken(), adopted.getFencingToken());
        assertEquals(original.getAuthorizingBucketEpoch(), adopted.getAuthorizingBucketEpoch());
        assertEquals(original.getLeaseExpireAt(), adopted.getLeaseExpireAt());
        assertEquals(original.getLeaseRenewSeq(), adopted.getLeaseRenewSeq());
    }

    private static Map<String, Object> appoint(String worker) {
        return Map.of("loadBalanceType", "APPOINT", "workerId", worker);
    }

    private static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private static TaskData running(ClusterFixture f, String run) throws Exception {
        f.await(() -> "RUNNING".equals(task(f.store.getRun(run)).getStatus()), "Worker Attempt must start");
        TaskData task = task(f.store.getRun(run));
        f.await(() -> f.calls(f.worker(task.getWorkerId()), task.getId()) == 1,
                "The business Handler must enter in its real Worker JVM");
        return task;
    }

    private static List<TaskAttempt> attempts(ClusterFixture f, TaskData task) {
        return new TaskAttemptRepository(f.jdbc.getDataSource()).listByTask(task.getId());
    }

    private static void awaitAdopted(ClusterFixture f, String run, BucketData old, String owner) throws Exception {
        try {
            f.await(() -> {
                BucketData current = f.buckets.getBucket(old.getId());
                RunData adopted = f.store.getRun(run);
                return owner.equals(current.getOwnerBrokerId()) && "ACTIVE".equals(current.getState())
                        && current.getEpoch() == old.getEpoch() + 1 && owner.equals(adopted.getBrokerId())
                        && f.jdbc.queryForObject("SELECT owner_epoch FROM ast_runs WHERE id=?", Long.class, run)
                        == current.getEpoch();
            }, Duration.ofSeconds(40), "New owner must adopt unfinished Run and activate its Bucket");
        } catch (AssertionError failure) {
            recoveryEvidence(f, old.getId(), run);
            throw failure;
        }
    }

    private static void recoveryEvidence(ClusterFixture f, int bucket, String run) throws Exception {
        f.evidence("recovery ownership and execution snapshot", Map.of(
                "dbNow", f.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class),
                "bucket", f.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", bucket),
                "run", f.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run),
                "jobs", f.jdbc.queryForList("SELECT * FROM ast_jobs WHERE run_id=?", run),
                "tasks", f.jdbc.queryForList("SELECT t.* FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id=?", run),
                "attempts", f.jdbc.queryForList("SELECT a.* FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id "
                        + "JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id=?", run),
                "members", f.jdbc.queryForList("SELECT * FROM ast_brokers")));
    }

    private static void kill(ClusterFixture.Child child) throws Exception {
        child.process.destroyForcibly();
        assertTrue(child.process.waitFor(10, TimeUnit.SECONDS), child.logs());
    }
}
