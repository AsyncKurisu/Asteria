package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.AttemptStatus;
import dev.asteria.storage.DelayReason;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static dev.asteria.test.Phase1E2ETest.appoint;
import static dev.asteria.test.Phase1E2ETest.task;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Admission is broker-local; the real Worker's bounded pool still arbitrates concurrent dispatches. */
class AdmissionControlE2ETest {
    private static final String WORKER_ID = "worker-A";
    private static final String BACKLOG_FULL = "DELAYED_BACKLOG_FULL";
    private static final String QUEUE_FULL_ACK = "QUEUE_FULL_BEFORE_START";
    private static final String REJECTED_ATTEMPT = "REJECTED_BEFORE_START";
    private static final Duration CAPACITY_MAX_AGE = Duration.ofSeconds(9);

    @Test
    void bothBrokersMayAdmitUsingTheLastIdleSnapshotAndWorkerRejectsOverflowUntilCapacityReturns() throws Exception {
        try (ClusterFixture fixture = ClusterFixture.workerBackpressure(Duration.ofSeconds(30), 3000, null)) {
            assertEquals(2, fixture.brokerCount);
            assertEquals(3, fixture.workers.size());
            String gate = "admission-capacity";
            var heldExecution = Map.<String, Object>of("dispatch", appoint(WORKER_ID), "parameters", Map.of("gate", gate));
            String blocker = fixture.triggerOwned("A", heldExecution);
            String triggerA = fixture.triggerOwned("A", heldExecution);
            String triggerB = fixture.triggerOwned("B", heldExecution);
            String expiring = fixture.triggerOwned("A", Map.of("dispatch", appoint(WORKER_ID), "timeoutMillis", 2500));

            FrameFaultProxy linkA = fixture.proxy(WORKER_ID, "A");
            FrameFaultProxy linkB = fixture.proxy(WORKER_ID, "B");
            List<FrameFaultProxy> links = List.of(linkA, linkB);
            fixture.await(() -> links.stream().allMatch(link -> latestAcknowledgedHeartbeat(link, 0, 0) != null),
                    "Both Brokers must receive a real idle Worker heartbeat");
            links.forEach(link -> link.setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT
                    && frame.getPayload().path("activeCount").asInt() > 0));

            try {
                String blockedRun = fixture.fire(blocker);
                fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(blockedRun)).getStatus()),
                        "Initial task must hold the sole Worker execution thread");
                fixture.await(() -> links.stream().allMatch(link -> link.snapshot().stream()
                                .anyMatch(frame -> frame.isDropped() && frame.getType() == MessageType.HEARTBEAT
                                        && frame.getPayload().path("activeCount").asInt() == 1)),
                        "Both Broker connections must withhold the update advertising the occupied execution slot");

                List<String> contenderRuns = fireConcurrently(fixture, triggerA, triggerB);
                TaskData taskA = task(fixture.store.getRun(contenderRuns.get(0)));
                TaskData taskB = task(fixture.store.getRun(contenderRuns.get(1)));
                fixture.await(() -> dispatchAck(linkA, taskA) != null && dispatchAck(linkB, taskB) != null,
                        "Both Brokers must reach the actual Worker using their last accepted idle capacity");
                FrameFaultProxy.Frame ackA = dispatchAck(linkA, taskA);
                FrameFaultProxy.Frame ackB = dispatchAck(linkB, taskB);
                assertValidIdleSnapshot(linkA, taskA, ackA);
                assertValidIdleSnapshot(linkB, taskB, ackB);
                boolean acceptedA = ackA.getPayload().path("accepted").asBoolean();
                boolean acceptedB = ackB.getPayload().path("accepted").asBoolean();
                assertTrue(acceptedA ^ acceptedB, "One contender can enter the single available queue slot");

                String acceptedRun = contenderRuns.get(acceptedA ? 0 : 1);
                String rejectedRun = contenderRuns.get(acceptedA ? 1 : 0);
                FrameFaultProxy.Frame rejection = acceptedA ? ackB : ackA;
                FrameFaultProxy rejectedLink = acceptedA ? linkB : linkA;
                assertEquals(QUEUE_FULL_ACK, rejection.getPayload().path("rejectionCode").asText());
                var firstDelay = new AtomicReference<Phase1E2ETest.ExecutionSnapshot>();
                fixture.await(() -> {
                    var observation = fixture.snapshot(rejectedRun);
                    TaskData current = task(observation.run);
                    if (!"DELAYED".equals(current.getStatus()) || current.getDelayCount() != 1) {
                        return false;
                    }
                    firstDelay.set(observation);
                    return true;
                }, "The explicit queue-full ACK must persist the first capacity delay");
                var rejected = firstDelay.get();
                TaskData rejectedTask = task(rejected.run);
                TaskAttempt rejectedAttempt = onlyAttempt(rejected.attempts, rejectedTask, AttemptStatus.FAILED);
                assertEquals(REJECTED_ATTEMPT, rejectedAttempt.getErrorCode());
                assertEquals("DELAYED", rejectedTask.getStatus());
                assertEquals("READY", rejected.run.getStatus());
                assertEquals("READY", rejected.run.getJobs().get(0).getStatus());
                assertEquals(DelayReason.WORKER_QUEUE_FULL, rejectedTask.getDelayReason());
                assertNotNull(rejectedAttempt.getFinishedTime());
                assertFalse(rejectedTask.getNextDispatchAt().isBefore(rejectedAttempt.getFinishedTime().plusSeconds(1)));
                assertNull(rejectedAttempt.getStartedTime());
                assertNull(rejectedTask.getStartedTime());
                assertEquals(0, fixture.calls(fixture.worker(WORKER_ID), rejectedTask.getId()));
                fixture.await(() -> "DISPATCHED".equals(task(fixture.store.getRun(acceptedRun)).getStatus()),
                        "The accepted contender is queued behind the blocked handler");

                links.forEach(link -> link.setDropPredicate(frame -> false));
                fixture.await(() -> links.stream().allMatch(link -> latestAcknowledgedHeartbeat(link, 1, 1) != null),
                        "Both Brokers must accept the fresh fully occupied capacity snapshot");
                String expiringRun = fixture.fire(expiring);
                fixture.await(() -> "DELAYED".equals(task(fixture.store.getRun(expiringRun)).getStatus()),
                        "Fresh full capacity must persist DELAYED before the original Task deadline");
                fixture.waitRun(expiringRun, "FAILED");
                var expired = fixture.snapshot(expiringRun);
                TaskData expiredTask = task(expired.run);
                assertEquals("DEAD", expiredTask.getStatus());
                assertEquals("Task timeout elapsed before execution", expiredTask.getErrorMessage());
                assertEquals(0, expiredTask.getRetryCount());
                assertEquals(0, expiredTask.getCurrentAttemptNo());
                assertEquals(0L, expiredTask.getLastFencingToken());
                assertTrue(expiredTask.getVersion() >= 2, "Durable delay must precede terminal timeout");
                assertTrue(expiredTask.getDelayCount() > 0);
                assertEquals(DelayReason.TEMPORARILY_OVERLOADED, expiredTask.getDelayReason());
                assertNull(expiredTask.getNextDispatchAt());
                assertTrue(expired.attempts.isEmpty());
                assertTrue(links.stream().flatMap(link -> link.snapshot().stream()).noneMatch(frame ->
                        frame.getType() == MessageType.DISPATCH_TASK
                                && expiredTask.getId().equals(frame.getPayload().path("taskId").asText())));

                assertEquals(1, fixture.snapshot(rejectedRun).attempts.size(),
                        "A stale or full capacity sample must not cause another physical dispatch");
                assertEquals(1, dispatches(rejectedLink, rejectedTask));
                fixture.await(() -> delayedCount(fixture, rejected.run.getBucketId()) == 1,
                        "A capacity delay must hold a quota slot while it is persisted");
                fixture.release(gate);
                fixture.waitRun(blockedRun, "SUCCESS");
                fixture.waitRun(acceptedRun, "SUCCESS");
                fixture.waitRun(rejectedRun, "SUCCESS");
                var accepted = fixture.snapshot(acceptedRun);
                onlyAttempt(accepted.attempts, task(accepted.run), AttemptStatus.SUCCESS);
                assertEquals(1, fixture.calls(fixture.worker(WORKER_ID), task(accepted.run).getId()));
                var recovered = fixture.snapshot(rejectedRun);
                TaskData finished = task(recovered.run);
                assertEquals(List.of(AttemptStatus.FAILED, AttemptStatus.SUCCESS),
                        recovered.attempts.stream().map(TaskAttempt::getStatus).toList());
                TaskAttempt historical = recovered.attempts.get(0);
                TaskAttempt succeeding = recovered.attempts.get(1);
                assertEquals(rejectedAttempt.getId(), historical.getId());
                assertEquals(REJECTED_ATTEMPT, historical.getErrorCode());
                assertNull(historical.getStartedTime());
                assertEquals(2, succeeding.getAttemptNo());
                assertTrue(succeeding.getFencingToken() > historical.getFencingToken());
                assertFalse(succeeding.getDispatchedTime().isBefore(rejectedTask.getNextDispatchAt()));
                assertEquals(rejectedTask.getExecutionId(), finished.getExecutionId());
                assertEquals(rejectedTask.getTimeoutAt(), finished.getTimeoutAt());
                assertEquals(0, finished.getRetryCount());
                assertEquals(1, fixture.calls(fixture.worker(WORKER_ID), finished.getId()));
                assertEquals(0, delayedCount(fixture, recovered.run.getBucketId()));
                fixture.evidence("typed queue-full refusal delayed then recovered under two advisory Brokers",
                        Map.of("acceptedRun", acceptedRun, "recoveredRun", rejectedRun, "timeoutRun", expiringRun,
                                "workerCapacityRejections", 1, "retryDueToBusinessFailure", 0,
                                "recoveredAttemptNo", succeeding.getAttemptNo(), "delayedTaskCount", 0));
            } finally {
                links.forEach(link -> link.setDropPredicate(frame -> false));
                fixture.release(gate);
            }
        }
    }

    @Test
    void lostAcceptAndQueueFullAcksBothRequireLeaseExpiry() throws Exception {
        try (ClusterFixture fixture = ClusterFixture.workerBackpressure(Duration.ofSeconds(12), 1500, null)) {
            var linkA = fixture.proxy(WORKER_ID, "A");
            var linkB = fixture.proxy(WORKER_ID, "B");
            String gate = "lost-dispatch-ack";
            String blocker = fixture.triggerOwned("A", Map.of("dispatch", appoint(WORKER_ID),
                    "parameters", Map.of("gate", gate)));
            String willQueue = fixture.triggerOwned("B", Map.of("dispatch", appoint(WORKER_ID)));
            String willReject = fixture.triggerOwned("A", Map.of("dispatch", appoint(WORKER_ID)));
            awaitIdleSnapshots(fixture, linkA, linkB);
            linkA.setDropPredicate(AdmissionControlE2ETest::busyHeartbeat);
            linkB.setDropPredicate(AdmissionControlE2ETest::busyHeartbeat);
            try {
                String blockingRun = fixture.fire(blocker);
                fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(blockingRun)).getStatus()),
                        "Worker must actually hold its only running slot");
                TaskData blockingTask = task(fixture.store.getRun(blockingRun));
                fixture.await(() -> dispatchAck(linkA, blockingTask) != null, "Blocker ACK must reach its Broker");
                linkA.setDropPredicate(AdmissionControlE2ETest::dropBusyHeartbeatsAndDispatchAcks);
                linkB.setDropPredicate(AdmissionControlE2ETest::dropBusyHeartbeatsAndDispatchAcks);

                String queuedRun = fixture.fire(willQueue);
                TaskData queuedTask = task(fixture.store.getRun(queuedRun));
                fixture.await(() -> droppedDispatchAck(linkB, queuedTask) != null, "Observe the lost accepting ACK");
                var accepted = droppedDispatchAck(linkB, queuedTask);
                assertTrue(accepted.getPayload().path("accepted").asBoolean());
                assertValidIdleSnapshot(linkB, queuedTask, accepted);

                String rejectedRun = fixture.fire(willReject);
                TaskData rejectedTask = task(fixture.store.getRun(rejectedRun));
                fixture.await(() -> droppedDispatchAck(linkA, rejectedTask) != null, "Observe the lost queue-full ACK");
                var refused = droppedDispatchAck(linkA, rejectedTask);
                assertFalse(refused.getPayload().path("accepted").asBoolean());
                assertEquals(QUEUE_FULL_ACK, refused.getPayload().path("rejectionCode").asText());
                assertValidIdleSnapshot(linkA, rejectedTask, refused);
                linkA.setDropPredicate(frame -> frame.getType() == MessageType.DISPATCH_ACK);
                linkB.setDropPredicate(frame -> frame.getType() == MessageType.DISPATCH_ACK);

                fixture.await(() -> List.of(queuedRun, rejectedRun).stream().allMatch(run ->
                                "UNKNOWN".equals(task(fixture.store.getRun(run)).getStatus())),
                        "Neither missing ACK can prove non-start to its Broker");
                for (String run : List.of(queuedRun, rejectedRun)) {
                    var beforeExpiry = fixture.snapshot(run);
                    TaskData task = task(beforeExpiry.run);
                    TaskAttempt attempt = onlyAttempt(beforeExpiry.attempts, task, AttemptStatus.UNKNOWN);
                    assertTrue(databaseNow(fixture).isBefore(attempt.getLeaseExpireAt()));
                    assertNull(attempt.getStartedTime());
                    assertNull(task.getNextDispatchAt());
                    assertEquals(0, task.getDelayCount());
                }
                for (String run : List.of(queuedRun, rejectedRun)) {
                    fixture.waitRun(run, "FAILED");
                    var afterExpiry = fixture.snapshot(run);
                    TaskData task = task(afterExpiry.run);
                    TaskAttempt lost = onlyAttempt(afterExpiry.attempts, task, AttemptStatus.LOST);
                    assertEquals("LEASE_EXPIRED", lost.getErrorCode());
                    assertFalse(lost.getFinishedTime().isBefore(lost.getLeaseExpireAt()));
                    assertNull(lost.getStartedTime());
                    assertNull(task.getRejectionReason());
                    assertEquals(0, task.getDelayCount());
                    assertEquals(0, fixture.calls(fixture.worker(WORKER_ID), task.getId()));
                }
                fixture.evidence("dropped capacity refusal and accepting ACK require Execution Lease expiry",
                        Map.of("queuedRun", queuedRun, "rejectedRun", rejectedRun, "droppedAcks", 2,
                                "physicalAttemptsBeforeExpiryPerRun", 1, "capacityDelays", 0));
            } finally {
                linkA.setDropPredicate(frame -> false);
                linkB.setDropPredicate(frame -> false);
                fixture.release(gate);
            }
        }
    }

    @Test
    void sustainedFullQueueExhaustsCapacityBudgetWithoutImmediateResubmission() throws Exception {
        try (ClusterFixture fixture = ClusterFixture.workerBackpressure(Duration.ofSeconds(30), 3000, 1)) {
            var linkA = fixture.proxy(WORKER_ID, "A");
            var linkB = fixture.proxy(WORKER_ID, "B");
            String gate = "exhaust-capacity-delay";
            var held = Map.<String, Object>of("dispatch", appoint(WORKER_ID), "parameters", Map.of("gate", gate));
            String blocker = fixture.triggerOwned("A", held);
            String queued = fixture.triggerOwned("A", held);
            String overload = fixture.triggerOwned("B", Map.of("dispatch", appoint(WORKER_ID),
                    "retry", Map.of("maxAttempts", 4)));
            awaitIdleSnapshots(fixture, linkA, linkB);
            linkA.setDropPredicate(AdmissionControlE2ETest::busyHeartbeat);
            linkB.setDropPredicate(AdmissionControlE2ETest::busyHeartbeat);
            try {
                String blockingRun = fixture.fire(blocker);
                fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(blockingRun)).getStatus()),
                        "Worker must actually hold its only running slot");
                String queuedRun = fixture.fire(queued);
                fixture.await(() -> "DISPATCHED".equals(task(fixture.store.getRun(queuedRun)).getStatus()),
                        "Fill the only physical queue slot");
                String rejectedRun = fixture.fire(overload);
                TaskData attempted = task(fixture.store.getRun(rejectedRun));
                fixture.await(() -> dispatchAck(linkB, attempted) != null, "Observe matched queue-full ACK");
                var refused = dispatchAck(linkB, attempted);
                assertEquals(QUEUE_FULL_ACK, refused.getPayload().path("rejectionCode").asText());
                assertValidIdleSnapshot(linkB, attempted, refused);

                fixture.waitRun(rejectedRun, "FAILED");
                var exhausted = fixture.snapshot(rejectedRun);
                TaskData dead = task(exhausted.run);
                TaskAttempt rejected = onlyAttempt(exhausted.attempts, dead, AttemptStatus.FAILED);
                assertEquals(REJECTED_ATTEMPT, rejected.getErrorCode());
                assertEquals("CAPACITY_DELAY_LIMIT_EXHAUSTED", dead.getRejectionReason().name());
                assertEquals(1L, dead.getDelayCount());
                assertFalse(dead.getDeadAt().isBefore(rejected.getFinishedTime().plusSeconds(1)));
                assertEquals(1, dispatches(linkB, dead), "Queue-full feedback must invalidate the old idle heartbeat");
                assertEquals(0, fixture.calls(fixture.worker(WORKER_ID), dead.getId()));
                assertEquals(0, delayedCount(fixture, exhausted.run.getBucketId()));
                fixture.evidence("sustained queue pressure exhausts the persisted capacity budget",
                        Map.of("run", rejectedRun, "delayCount", dead.getDelayCount(), "retryCount", dead.getRetryCount(),
                                "workerCapacityRejections", 1, "physicalDispatches", dispatches(linkB, dead)));
            } finally {
                linkA.setDropPredicate(frame -> false);
                linkB.setDropPredicate(frame -> false);
                fixture.release(gate);
            }
        }
    }

    @Test
    void fullBucketRejectsUnacceptedManualRunsAndRecordsAcceptedAndScheduledFailures() throws Exception {
        try (ClusterFixture fixture = ClusterFixture.delayedRecovery(false)) {
            String gate = "bounded-backlog";
            String blocker = fixture.triggerOwned("A", Map.of("dispatch", appoint(WORKER_ID),
                    "parameters", Map.of("gate", gate)));
            String overloaded = fixture.triggerOwned("A", Map.of("dispatch", appoint(WORKER_ID),
                    "retry", Map.of("maxRetry", 3, "retryIntervalMillis", 100)));
            int bucketId = fixture.buckets.bucketFor(overloaded);
            String independent = fixture.triggerOwned("B", Map.of("dispatch", appoint("worker-B")));
            String expiring = fixture.triggerOwned("B", Map.of("dispatch", appoint(WORKER_ID), "timeoutMillis", 5000));
            String scheduled = fixture.triggerOwned("B", Map.of("dispatch", appoint(WORKER_ID), "schedule",
                    Map.of("type", "FIXED_DELAY", "initialDelayMillis", 600_000, "intervalMillis", 600_000)));
            var busyLink = fixture.proxy(WORKER_ID, "A");
            var busyOtherLink = fixture.proxy(WORKER_ID, "B");
            var freeLink = fixture.proxy("worker-B", "B");
            fixture.await(() -> latestAcknowledgedHeartbeat(busyLink, 0, 0) != null
                            && latestAcknowledgedHeartbeat(freeLink, 0, 0) != null,
                    "Both Workers must advertise idle capacity before the test admits work");
            String blockingRun = fixture.fire(blocker);
            try {
                fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(blockingRun)).getStatus())
                                && latestAcknowledgedHeartbeat(busyLink, 1, 0) != null
                                && latestAcknowledgedHeartbeat(busyOtherLink, 1, 0) != null,
                        "Both Brokers must see the Worker execution slot held by a live handler");

                String firstRun;
                String secondRun;
                try (var pause = JvmPause.attach(fixture.a.debugPort)) {
                    // Hold dispatcher threads, leaving HTTP and Bucket renewal threads running.
                    pause.holdMethod("dev.asteria.broker.task.TaskService", "defer");
                    firstRun = fixture.fire(overloaded);
                    pause.awaitHeldMethod("defer", Duration.ofSeconds(10));
                    secondRun = fixture.fire(overloaded);
                    pause.awaitHeldMethod("defer", Duration.ofSeconds(10));
                    assertEquals(0, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks t "
                            + "JOIN ast_jobs j ON t.job_id=j.id JOIN ast_runs r ON j.run_id=r.id "
                            + "WHERE r.bucket_id=? AND t.status='DELAYED'", Integer.class, bucketId));
                }
                fixture.await(() -> {
                    String first = task(fixture.store.getRun(firstRun)).getStatus();
                    String second = task(fixture.store.getRun(secondRun)).getStatus();
                    return "DELAYED".equals(first) && "DEAD".equals(second)
                            || "DEAD".equals(first) && "DELAYED".equals(second);
                }, "Two already accepted Runs must contend for exactly one persistent delay slot");
                String rejectedRun = "DEAD".equals(task(fixture.store.getRun(firstRun)).getStatus())
                        ? firstRun : secondRun;
                assertDeadRejection(fixture, rejectedRun);
                assertEquals(1, delayedCount(fixture, bucketId));
                assertBacklog429(fixture.requestWhenOwned(fixture.a, "POST", "/triggers/" + overloaded + "/fire",
                        null, bucketId), bucketId);
                assertEquals(2, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?",
                        Integer.class, overloaded), "The rejected third request must not create a Run");

                String scheduleId = fixture.jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=?",
                        String.class, scheduled);
                String occurrence = dueOccurrence(fixture, scheduleId, bucketId);
                fixture.await(() -> fixture.jdbc.queryForObject(
                        "SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=? AND status='FAILED'", Integer.class,
                        occurrence) == 1, "The real scheduler must settle the due Occurrence with a failed Run");
                String scheduledRun = fixture.jdbc.queryForObject("SELECT id FROM ast_runs WHERE occurrence_id=?",
                        String.class, occurrence);
                TaskData scheduledTask = assertDeadRejection(fixture, scheduledRun);
                assertEquals("TRIGGERED", fixture.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?",
                        String.class, occurrence));
                fixture.await(() -> Boolean.TRUE.equals(fixture.jdbc.queryForObject(
                        "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, scheduledRun)),
                        "Fixed Delay must consume the overload failure feedback");
                long finished = fixture.jdbc.queryForObject("SELECT feedback_completed_at_ms FROM ast_runs WHERE id=?",
                        Long.class, scheduledRun);
                assertEquals(1, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences "
                        + "WHERE schedule_id=? AND fire_time_ms=?", Integer.class, scheduleId, finished + 600_000));
                JsonNode dead = fixture.json(fixture.b, "GET", "/tasks/dead?triggerId=" + scheduled, null);
                assertEquals(1, dead.path("items").size());
                assertEquals(BACKLOG_FULL, dead.path("items").get(0).path("task").path("rejectionReason").asText());
                assertBacklog429(fixture.requestWhenOwned(fixture.a, "POST", "/tasks/" + scheduledTask.getId()
                        + "/manual-retry", Map.of("expectedVersion", scheduledTask.getVersion(), "reason", "check quota"),
                        bucketId), bucketId);
                assertEquals(0, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_manual_retries WHERE task_id=?",
                        Integer.class, scheduledTask.getId()));

                fixture.completed(independent, "SUCCESS");
                var leaseBefore = fixture.buckets.getBucket(bucketId).getLeaseExpireAt();
                String expiringRun = fixture.fire(expiring);
                var rejectedRequests = new AtomicInteger();
                fixture.await(() -> {
                    assertBacklog429(fixture.requestWhenOwned(fixture.a, "POST", "/triggers/" + overloaded + "/fire",
                            null, bucketId), bucketId);
                    rejectedRequests.incrementAndGet();
                    assertEquals(1, delayedCount(fixture, bucketId));
                    return rejectedRequests.get() >= 3
                            && fixture.buckets.getBucket(bucketId).getLeaseExpireAt().isAfter(leaseBefore)
                            && "FAILED".equals(fixture.store.getRun(expiringRun).getStatus());
                }, Duration.ofSeconds(12), "Renewal and timeout must keep advancing during repeated overload rejection");
                var timedOut = fixture.snapshot(expiringRun);
                assertEquals("Task timeout elapsed before execution", task(timedOut.run).getErrorMessage());
                assertTrue(task(timedOut.run).getDelayCount() > 0);
                assertNull(task(timedOut.run).getRejectionReason());
                assertTrue(timedOut.attempts.isEmpty());
                assertEquals(0, delayedCount(fixture, timedOut.run.getBucketId()));
                assertEquals(2, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?",
                        Integer.class, overloaded));
                assertEquals(1, delayedCount(fixture, bucketId));
                assertEquals(1, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=?",
                        Integer.class, occurrence));
                fixture.evidence("One Bucket held its quota while scheduled rejection and independent work remained queryable",
                        Map.of("bucketId", bucketId, "delayed", 1, "occurrence", occurrence, "scheduledRun", scheduledRun,
                                "rejectedRequests", rejectedRequests.get(), "timeoutRun", expiringRun));
            } finally {
                fixture.release(gate);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void heldAdmissionDelaySurvivesBrokerRestartOrFailover(boolean failover) throws Exception {
        try (ClusterFixture fixture = ClusterFixture.delayedRecovery(failover)) {
            String gate = "persisted-admission-delay";
            String blocker = fixture.triggerOwned("A", Map.of("dispatch", appoint(WORKER_ID),
                    "parameters", Map.of("gate", gate, "ignoreInterrupt", true)));
            String waiting = fixture.triggerOwned("A", Map.of("dispatch", appoint(WORKER_ID), "timeoutMillis", 120_000));
            String blockedRun = fixture.fire(blocker);
            try {
                fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(blockedRun)).getStatus()),
                        "The Worker must hold its only execution slot");
                FrameFaultProxy linkA = fixture.proxy(WORKER_ID, "A");
                fixture.await(() -> latestAcknowledgedHeartbeat(linkA, 1, 0) != null,
                        "The initial owner must observe the occupied execution slot");

                String runId = fixture.fire(waiting);
                fixture.await(() -> "DELAYED".equals(task(fixture.store.getRun(runId)).getStatus()),
                        "The initial owner must persist the deferred Task");
                var before = fixture.snapshot(runId);
                TaskData deferred = task(before.run);
                assertEquals(DelayReason.TEMPORARILY_OVERLOADED, deferred.getDelayReason());
                assertEquals(1, deferred.getDelayCount());
                assertEquals(0, deferred.getRetryCount());
                assertEquals(0, deferred.getCurrentAttemptNo());
                assertTrue(before.attempts.isEmpty());
                assertEquals("READY", before.run.getStatus(), "Only the Task exposes DELAYED");
                assertEquals(1, delayedCount(fixture, before.run.getBucketId()));

                String newOwner = failover ? "B" : "A";
                var oldBucket = fixture.buckets.getBucket(before.run.getBucketId());
                ClusterFixture.Child previous = fixture.a;
                if (failover) {
                    assertTrue(previous.process.destroyForcibly().waitFor(10, TimeUnit.SECONDS));
                } else {
                    previous.close();
                    fixture.restartBroker(previous, false);
                }
                fixture.await(() -> {
                    var bucket = fixture.buckets.getBucket(before.run.getBucketId());
                    var run = fixture.store.getRun(runId);
                    return newOwner.equals(bucket.getOwnerBrokerId()) && "ACTIVE".equals(bucket.getState())
                            && bucket.getEpoch() > oldBucket.getEpoch() && newOwner.equals(run.getBrokerId())
                            && Long.valueOf(bucket.getEpoch()).equals(run.getOwnerEpoch());
                }, Duration.ofSeconds(30), "The next owner must adopt the unfinished Run at a new epoch");
                var adopted = fixture.snapshot(runId);
                assertEquals(Json.write(deferred), Json.write(task(adopted.run)));
                assertTrue(adopted.attempts.isEmpty());
                assertEquals("READY", adopted.run.getStatus());
                assertEquals(1, delayedCount(fixture, before.run.getBucketId()));
                if (failover) {
                    assertBacklog429(fixture.requestWhenOwned(fixture.b, "POST", "/triggers/" + waiting + "/fire",
                            null, before.run.getBucketId()), before.run.getBucketId());
                }

                var newLink = fixture.proxy(WORKER_ID, newOwner);
                FrameFaultProxy.Frame beforeRelease = latestAcknowledgedHeartbeat(newLink, 0, 0);
                fixture.release(gate);
                fixture.await(() -> {
                    FrameFaultProxy.Frame current = latestAcknowledgedHeartbeat(newLink, 0, 0);
                    return current != null && (beforeRelease == null
                            || current.getObservedAtNanos() > beforeRelease.getObservedAtNanos());
                }, "The current owner must receive a new idle capacity heartbeat");
                assertTrue(deferred.getNextDispatchAt().isAfter(databaseNow(fixture)),
                        "Capacity must become available ahead of the persisted due time");
                assertTrue(fixture.snapshot(runId).attempts.isEmpty(), "Idle capacity cannot bypass the persisted deadline");

                fixture.await(() -> "SUCCESS".equals(fixture.store.getRun(runId).getStatus()), Duration.ofSeconds(55),
                        "Due Task must resume after adoption even when admission is disabled on restart");
                var completed = fixture.snapshot(runId);
                TaskData finalTask = task(completed.run);
                TaskAttempt concrete = onlyAttempt(completed.attempts, finalTask, AttemptStatus.SUCCESS);
                assertEquals(deferred.getExecutionId(), finalTask.getExecutionId());
                assertEquals(deferred.getTimeoutAt(), finalTask.getTimeoutAt());
                assertEquals(1, finalTask.getDelayCount());
                assertNull(finalTask.getNextDispatchAt());
                assertNull(finalTask.getDelayReason());
                assertFalse(concrete.getDispatchedTime().isBefore(deferred.getNextDispatchAt()));
                assertEquals(adopted.run.getOwnerEpoch(), concrete.getAuthorizingBucketEpoch());
                assertEquals(1, fixture.calls(fixture.worker(WORKER_ID), finalTask.getId()));
                assertEquals(0, delayedCount(fixture, before.run.getBucketId()));
                String newRun = fixture.fire(waiting);
                ClusterFixture.Child owner = failover ? fixture.b : fixture.a;
                fixture.await(() -> "SUCCESS".equals(fixture.json(owner, "GET", "/runs/" + newRun, null)
                        .path("status").asText()), "The surviving owner must accept and complete a new Run");
                fixture.evidence("persisted capacity delay released by the current Bucket owner",
                        Map.of("failover", failover, "dueAt", deferred.getNextDispatchAt(), "executionId", finalTask.getExecutionId(),
                                "owner", newOwner, "epoch", concrete.getAuthorizingBucketEpoch(), "admissionEnabled", failover));
            } finally {
                fixture.release(gate);
            }
        }
    }

    private static Instant databaseNow(ClusterFixture fixture) {
        return Instant.ofEpochMilli(fixture.jdbc.queryForObject(
                "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class));
    }

    private static int delayedCount(ClusterFixture fixture, int bucketId) {
        return fixture.jdbc.queryForObject("SELECT delayed_task_count FROM ast_buckets WHERE id=?", Integer.class, bucketId);
    }

    private static void assertBacklog429(HttpResponse<String> response, int bucketId) {
        assertEquals(429, response.statusCode(), response.body());
        assertEquals("1", response.headers().firstValue("Retry-After").orElseThrow());
        JsonNode error = Json.read(response.body(), JsonNode.class);
        assertEquals(BACKLOG_FULL, error.path("reason").asText());
        assertEquals(bucketId, error.path("bucketId").asInt(-1));
        assertTrue(error.path("retryable").asBoolean());
    }

    private static TaskData assertDeadRejection(ClusterFixture fixture, String runId) throws Exception {
        var snapshot = fixture.snapshot(runId);
        TaskData task = task(snapshot.run);
        assertEquals("FAILED", snapshot.run.getStatus());
        assertEquals("FAILED", snapshot.run.getJobs().get(0).getStatus());
        assertEquals("DEAD", task.getStatus());
        assertNotNull(task.getDeadAt());
        assertEquals(0, task.getRetryCount());
        assertEquals(0, task.getCurrentAttemptNo());
        assertTrue(snapshot.attempts.isEmpty());
        assertEquals(0, fixture.calls(fixture.worker(WORKER_ID), task.getId()));
        JsonNode details = fixture.json(fixture.b, "GET", "/tasks/" + task.getId(), null);
        assertEquals(BACKLOG_FULL, details.path("task").path("rejectionReason").asText());
        return task;
    }

    /** Selects a due point in the exact saturated Bucket without relying on a random production UUID. */
    private static String dueOccurrence(ClusterFixture fixture, String scheduleId, int bucketId) {
        String id = IntStream.range(0, 1024)
                .mapToObj(index -> UUID.nameUUIDFromBytes((scheduleId + index).getBytes(StandardCharsets.UTF_8)).toString())
                .filter(candidate -> Math.floorMod(candidate.hashCode(), 64) == bucketId).findFirst().orElseThrow();
        assertEquals(bucketId, fixture.buckets.bucketFor(id));
        long now = databaseNow(fixture).toEpochMilli();
        fixture.jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) "
                        + "VALUES (?,?,?,'WAITING',?,?)", id, scheduleId, now, now, bucketId);
        return id;
    }

    private static List<String> fireConcurrently(ClusterFixture fixture, String triggerA, String triggerB) throws Exception {
        var requests = Executors.newFixedThreadPool(2);
        try {
            var start = new CyclicBarrier(2);
            var runA = requests.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return fixture.fire(triggerA);
            });
            var runB = requests.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return fixture.fire(triggerB);
            });
            return List.of(runA.get(8, TimeUnit.SECONDS), runB.get(8, TimeUnit.SECONDS));
        } finally {
            requests.shutdownNow();
            assertTrue(requests.awaitTermination(5, TimeUnit.SECONDS), "Trigger request threads must exit");
        }
    }

    private static TaskAttempt onlyAttempt(List<TaskAttempt> attempts, TaskData task, AttemptStatus status) {
        assertEquals(1, attempts.size());
        TaskAttempt attempt = attempts.get(0);
        assertEquals(status, attempt.getStatus());
        assertEquals(task.getId(), attempt.getTaskId());
        assertEquals(WORKER_ID, attempt.getWorkerId());
        assertEquals(1, attempt.getAttemptNo());
        assertEquals(1, task.getCurrentAttemptNo());
        long activeToken = status == AttemptStatus.LOST ? attempt.getFencingToken() + 1 : attempt.getFencingToken();
        assertEquals(activeToken, task.getLastFencingToken());
        assertEquals(0, task.getRetryCount());
        return attempt;
    }

    private static void assertValidIdleSnapshot(FrameFaultProxy link, TaskData task, FrameFaultProxy.Frame reply) {
        FrameFaultProxy.Frame dispatch = link.snapshot().stream()
                .filter(frame -> frame.getType() == MessageType.DISPATCH_TASK && !frame.isDropped()
                        && frame.getConnectionId() == reply.getConnectionId() && frame.getRequestId() == reply.getRequestId()
                        && task.getId().equals(frame.getPayload().path("taskId").asText()))
                .findFirst().orElseThrow();
        FrameFaultProxy.Frame heartbeat = latestAcknowledgedHeartbeat(link, 0, 0, dispatch.getObservedAtNanos());
        assertNotNull(heartbeat);
        assertEquals(heartbeat.getConnectionId(), dispatch.getConnectionId());
        long age = dispatch.getObservedAtNanos() - heartbeat.getObservedAtNanos();
        assertTrue(age >= 0 && age < CAPACITY_MAX_AGE.toNanos(), "Dispatch needs a still-fresh idle sample");
        assertEquals(task.getExecutionId(), dispatch.getPayload().path("executionId").asText());
        assertEquals(1, dispatch.getPayload().path("attemptNo").asInt());
    }

    private static FrameFaultProxy.Frame dispatchAck(FrameFaultProxy link, TaskData task) {
        return dispatchAck(link, task, false);
    }

    private static FrameFaultProxy.Frame droppedDispatchAck(FrameFaultProxy link, TaskData task) {
        return dispatchAck(link, task, true);
    }

    private static FrameFaultProxy.Frame dispatchAck(FrameFaultProxy link, TaskData task, boolean dropped) {
        return link.snapshot().stream()
                .filter(frame -> frame.getType() == MessageType.DISPATCH_ACK && frame.isDropped() == dropped
                        && task.getId().equals(frame.getPayload().path("taskId").asText()))
                .findFirst().orElse(null);
    }

    private static long dispatches(FrameFaultProxy link, TaskData task) {
        return link.snapshot().stream().filter(frame -> frame.getType() == MessageType.DISPATCH_TASK
                && !frame.isDropped() && task.getId().equals(frame.getPayload().path("taskId").asText())).count();
    }

    private static void awaitIdleSnapshots(ClusterFixture fixture, FrameFaultProxy... links) throws Exception {
        fixture.await(() -> List.of(links).stream().allMatch(link -> latestAcknowledgedHeartbeat(link, 0, 0) != null),
                "All target Brokers must receive a real idle Worker heartbeat");
    }

    private static boolean busyHeartbeat(FrameFaultProxy.Frame frame) {
        return frame.getType() == MessageType.HEARTBEAT && frame.getPayload().path("activeCount").asInt() > 0;
    }

    private static boolean dropBusyHeartbeatsAndDispatchAcks(FrameFaultProxy.Frame frame) {
        return busyHeartbeat(frame) || frame.getType() == MessageType.DISPATCH_ACK;
    }

    private static FrameFaultProxy.Frame latestAcknowledgedHeartbeat(FrameFaultProxy link, int active, int queued) {
        return latestAcknowledgedHeartbeat(link, active, queued, Long.MAX_VALUE);
    }

    private static FrameFaultProxy.Frame latestAcknowledgedHeartbeat(FrameFaultProxy link, int active, int queued,
                                                                    long beforeNanos) {
        var frames = link.snapshot();
        var acknowledgements = new HashSet<List<Long>>();
        for (int index = frames.size() - 1; index >= 0; index--) {
            var frame = frames.get(index);
            if (frame.isDropped() || frame.getObservedAtNanos() >= beforeNanos) {
                continue;
            }
            var identity = List.of(frame.getConnectionId(), frame.getRequestId());
            if (frame.getType() == MessageType.HEARTBEAT_ACK && frame.getPayload().path("accepted").asBoolean()) {
                acknowledgements.add(identity);
            } else if (frame.getType() == MessageType.HEARTBEAT && acknowledgements.contains(identity)) {
                var body = frame.getPayload();
                if (body.path("activeCount").asInt(-1) == active && body.path("queuedCount").asInt(-1) == queued) {
                    return frame;
                }
            }
        }
        return null;
    }
}
