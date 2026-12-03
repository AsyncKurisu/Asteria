package dev.asteria.storage;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Logical identity and physical history are exercised through the production store. */
class TaskAttemptStoreIT {
    private final Instant now = Instant.parse("2026-10-21T00:00:00Z");
    private final List<String> triggers = new ArrayList<>();
    private JdbcTemplate jdbc;
    private JdbcTaskStore store;
    private JdbcTemplate schemaAdmin;
    private String schemaName;
    private TestBrokerResources broker;
    private TaskAttemptRepository repository;
    private TransactionTemplate transaction;

    @Test
    void persistedLeaseUsesDatabaseGrantTimeAndSurvivesAckAndRetry() {
        store = broker.newTaskStore(java.time.Duration.ofMillis(1250));
        TaskData initial = task(create(1, 10, 0, null));
        long before = jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
        assertTrue(TaskEvents.assign(store, initial.getId(), "worker", now));
        long after = jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
        TaskAttempt first = repository.find(initial.getId(), 1).orElseThrow();
        assertTrue(first.getDispatchedTime().toEpochMilli() >= before);
        assertTrue(first.getDispatchedTime().toEpochMilli() <= after);
        assertNotEquals(now, first.getDispatchedTime(), "Queued Broker event time is not the lease authority");
        assertEquals(first.getDispatchedTime().plusMillis(1250), first.getLeaseExpireAt());
        assertEquals(1L, first.getFencingToken());
        assertEquals(1, saved(initial).getLastFencingToken());
        TaskEvents.acknowledge(store, initial.getId(), now);
        assertEquals("DISPATCHED", saved(initial).getStatus());
        assertEquals(first.getLeaseExpireAt(), repository.find(initial.getId(), 1).orElseThrow().getLeaseExpireAt());
        TaskData running = saved(initial);
        assertTrue(apply(store, report(TaskEvent.Type.STARTED, running, null, null, false, null)).isApplied());
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, saved(initial), null, "retry", true, null)).isApplied());
        assertTrue(TaskEvents.assign(store, initial.getId(), "worker", now.plusMillis(10)));
        TaskAttempt second = repository.find(initial.getId(), 2).orElseThrow();
        assertEquals(2L, second.getFencingToken());
        assertEquals(2, saved(initial).getLastFencingToken());
        assertEquals(first.getLeaseExpireAt(), repository.find(initial.getId(), 1).orElseThrow().getLeaseExpireAt());
    }

    @Test
    void exhaustedFencingCounterFailsWithoutWrappingOrCreatingAnAttempt() {
        TaskData task = task(create(5, 0, 0, null));
        jdbc.update("UPDATE ast_tasks SET last_fencing_token=? WHERE id=?", Long.MAX_VALUE, task.getId());
        TaskData full = saved(task);
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH,
                full, "worker", now, null)).isApplied());
        assertEquals("DEAD", saved(task).getStatus());
        assertEquals(Long.MAX_VALUE, saved(task).getLastFencingToken());
        assertEquals(0, attempts(task));
        assertEquals("FAILED", store.runForTask(task.getId()).getStatus());
    }

    @Test
    void independentRetryScannersReadingTheSameCandidateClaimOnlyOneNextAttempt() throws Exception {
        TaskData initial = task(create(1, 10, 10000, null));
        TaskData first = begin(initial);
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, first, null,
                "retry candidate", true, null)).isApplied());
        Instant due = now.plusMillis(10);
        CountDownLatch scanned = new CountDownLatch(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            List<java.util.concurrent.Future<TaskTransitionResult>> claims = new ArrayList<>();
            for (String worker : List.of("scanner-a-worker", "scanner-b-worker")) {
                claims.add(pool.submit(() -> {
                    // Each scanner reads and claims through its own store and JDBC transactions.
                    JdbcTaskStore scanner = broker.newTaskStore();
                    TaskData candidate = scanner.dueRetryTasks(due, 100).stream()
                            .filter(task -> task.getId().equals(initial.getId())).findFirst().orElseThrow();
                    scanned.countDown();
                    assertTrue(scanned.await(5, TimeUnit.SECONDS), "Both scanners must read before claiming");
                    return apply(scanner, TaskEvent.local(TaskEvent.Type.PREPARE_RETRY,
                            candidate, worker, due, null));
                }));
            }
            List<TaskTransitionResult> results = new ArrayList<>();
            for (var claim : claims) {
                results.add(claim.get(10, TimeUnit.SECONDS));
            }
            assertEquals(1, results.stream().filter(TaskTransitionResult::isApplied).count());
            assertEquals(1, results.stream().filter(result -> !result.isAccepted()).count());
            TaskData current = saved(initial);
            assertEquals("DISPATCHING", current.getStatus());
            assertEquals(initial.getExecutionId(), current.getExecutionId());
            assertEquals(initial.getTimeoutAt(), current.getTimeoutAt());
            assertEquals(2, current.getCurrentAttemptNo());
            assertEquals(2, current.getLastFencingToken());
            assertEquals(List.of(1L, 2L), repository.listByTask(initial.getId()).stream()
                    .map(TaskAttempt::getFencingToken).toList());
            assertEquals(1, current.getRetryCount());
            assertEquals(List.of(1, 2), repository.listByTask(initial.getId()).stream()
                    .map(TaskAttempt::getAttemptNo).toList());
            assertEquals(AttemptStatus.FAILED, repository.find(initial.getId(), 1).orElseThrow().getStatus());
            assertEquals(current.getWorkerId(), repository.find(initial.getId(), 2).orElseThrow().getWorkerId());
            assertTrue(store.dueRetryTasks(due.plusSeconds(1), 100).stream()
                    .noneMatch(task -> task.getId().equals(initial.getId())));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentDueRetryClaimInsertsOneAttemptAndRollsBackOnCasPersistenceFailure() throws Exception {
        TaskData initial = task(create(2, 10, 10000, null));
        TaskData first = begin(initial);
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, first, null, "first", true, null)).isApplied());
        TaskData waiting = saved(initial);
        assertFalse(apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, waiting,
                "next", now.plusMillis(9), null)).isApplied());
        assertEquals(1, attempts(initial));
        String constraint = "p2_m4_retry_failure";
        jdbc.execute("ALTER TABLE ast_tasks ADD CONSTRAINT " + constraint + " CHECK "
                + "(id <> '" + initial.getId() + "' OR current_attempt_no <> 2)");
        try {
            assertThrows(RuntimeException.class, () -> apply(store, TaskEvent.local(
                    TaskEvent.Type.PREPARE_RETRY, waiting, "next", now.plusMillis(10), null)));
            assertEquals(waiting.getVersion(), saved(initial).getVersion());
            assertEquals("RETRY_WAIT", saved(initial).getStatus());
            assertEquals(1, attempts(initial));
            assertEquals(waiting.getLastFencingToken(), saved(initial).getLastFencingToken());
        } finally {
            jdbc.execute("ALTER TABLE ast_tasks DROP CHECK " + constraint);
        }
        List<TaskTransitionResult> claims = race(
                TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, waiting, "a", now.plusMillis(10), null),
                TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, waiting, "b", now.plusMillis(10), null));
        assertEquals(1, claims.stream().filter(TaskTransitionResult::isApplied).count());
        TaskData second = saved(initial);
        assertEquals("DISPATCHING", second.getStatus());
        assertEquals(2, attempts(initial));
        assertEquals(2, second.getCurrentAttemptNo());
        assertEquals(1, second.getRetryCount());
        assertEquals(initial.getExecutionId(), second.getExecutionId());
        assertEquals(initial.getTimeoutAt(), second.getTimeoutAt());
        assertEquals("first", repository.find(initial.getId(), 1).orElseThrow().getErrorMessage());
        assertFalse(apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, waiting,
                "loser", now.plusMillis(10), null)).isApplied());
    }

    @Test
    void exponentialWaitIsPersistedOnceAndRoutingFailuresUseFiniteLogicalBudget() {
        java.util.concurrent.atomic.AtomicInteger samples = new java.util.concurrent.atomic.AtomicInteger();
        store = broker.newTaskStore(() -> {
            samples.incrementAndGet();
            return 0.5;
        });
        TaskData task = task(createConfigured("""
                {"retry":{"type":"EXPONENTIAL","maxAttempts":4,
                  "baseDelayMillis":100,"maxDelayMillis":250,"jitterRatio":0.2}}
                """, null));
        Instant failureAt = now;
        long[] expected = {100, 200, 250};
        for (int retry = 0; retry < expected.length; retry++) {
            TaskData before = saved(task);
            TaskEvent event = TaskEvent.local(TaskEvent.Type.ROUTING_FAILED, before, null, failureAt, "no candidate");
            assertTrue(apply(store, event).isApplied());
            TaskData waiting = saved(task);
            assertEquals("RETRY_WAIT", waiting.getStatus());
            assertEquals(failureAt.plusMillis(expected[retry]), waiting.getNextRetryAt());
            assertEquals(retry + 1, waiting.getRetryCount());
            assertEquals(retry + 1, samples.get());
            assertFalse(apply(store, event).isApplied());
            assertEquals(waiting.getVersion(), saved(task).getVersion());
            assertEquals(retry + 1, samples.get());
            assertTrue(store.dueRetryTasks(failureAt, 100).stream().noneMatch(value -> value.getId().equals(task.getId())));
            failureAt = waiting.getNextRetryAt();
            assertTrue(store.dueRetryTasks(failureAt, 100).stream().anyMatch(value -> value.getId().equals(task.getId())));
            assertEquals(waiting.getNextRetryAt(), saved(task).getNextRetryAt());
        }
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.ROUTING_FAILED, saved(task),
                null, failureAt, "no candidate")).isApplied());
        assertEquals("DEAD", saved(task).getStatus());
        assertEquals(0, attempts(task));
        assertEquals(0, saved(task).getCurrentAttemptNo());
        assertEquals(3, samples.get());
        assertEquals("FAILED", store.runForTask(task.getId()).getStatus());
    }

    @Test
    void unsentProofFailsAttemptButUncertainSendRemainsFrozen() {
        TaskData initial = task(create(1, 10, 0, null));
        assertTrue(TaskEvents.assign(store, initial.getId(), "worker", now));
        TaskData assigned = saved(initial);
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.DISPATCH_NOT_SENT, assigned,
                "worker", now, "payload construction failed before request")).isApplied());
        assertEquals("RETRY_WAIT", saved(initial).getStatus());
        assertEquals("DISPATCH_NOT_SENT", repository.find(initial.getId(), 1).orElseThrow().getErrorCode());
        assertTrue(TaskEvents.assign(store, initial.getId(), "worker", now.plusMillis(10)));
        TaskData second = saved(initial);
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.DISPATCH_UNKNOWN, second,
                "worker", now.plusMillis(11), "write outcome unknown")).isApplied());
        TaskData unknown = saved(initial);
        assertEquals("UNKNOWN", unknown.getStatus());
        assertFalse(apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, unknown,
                "worker", now.plusSeconds(10), null)).isApplied());
        assertFalse(apply(store, TaskEvent.local(TaskEvent.Type.DISPATCH_NOT_SENT, unknown,
                "worker", now.plusSeconds(10), "cannot prove unsent")).isApplied());
        assertEquals(2, attempts(initial));
    }

    @Test
    void capturedOldAttemptReportsFromSameWorkerCannotAffectNewAttempt() {
        TaskData initial = task(create(1, 10, 0, null));
        TaskEvent staleRouting = TaskEvent.local(TaskEvent.Type.ROUTING_FAILED, initial, null, now, "queued");
        apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH, initial, "worker", now, null));
        TaskData first = saved(initial);
        TaskEvent lateAck = TaskEvent.local(TaskEvent.Type.DISPATCH_ACK, first, "worker", now, null);
        assertTrue(apply(store, report(TaskEvent.Type.STARTED, first, null, null, false, null)).isApplied());
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, first, null, "first", true, null)).isApplied());
        TaskData failed = saved(initial);
        TaskEvent failedAgain = report(TaskEvent.Type.FAILED, first, null, "first", true, null);
        assertEquals(TransitionDisposition.DUPLICATE, apply(store, failedAgain).getDisposition());
        assertEquals(failed.getVersion(), saved(initial).getVersion());
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, failed,
                "worker", now.plusMillis(11), null)).isApplied());
        assertTrue(apply(store, report(TaskEvent.Type.STARTED, saved(initial), null,
                null, false, null)).isApplied());
        TaskData second = saved(initial);
        assertEquals("RUNNING", second.getStatus());
        List<TaskEvent> oldReports = List.of(failedAgain, lateAck, staleRouting,
                report(TaskEvent.Type.STARTED, first, null, null, false, null),
                report(TaskEvent.Type.SUCCESS, first, "{}", null, false, null),
                report(TaskEvent.Type.STOPPED, first, null, null, true, "TIMEOUT"),
                TaskEvent.local(TaskEvent.Type.DISPATCH_UNKNOWN, first, "worker", now, "late RPC"));
        for (TaskEvent event : oldReports) {
            assertEquals(TransitionDisposition.REJECTED, apply(store, event).getDisposition(),
                    event.getType().name());
            assertEquals(second.getVersion(), saved(initial).getVersion());
        }
        assertEquals(2, number(initial));
        assertEquals("FAILED", attemptStatus(initial, 1));
        assertEquals("first", repository.find(initial.getId(), 1).orElseThrow().getErrorMessage());
        assertEquals("RUNNING", attemptStatus(initial, 2));
    }

    @Test
    void concurrentTerminalReportsUseFirstCommittedResultAndDoNotRewriteAggregates() throws Exception {
        TaskData initial = task(create(0, 0, 0, null));
        TaskData running = begin(initial);
        List<TaskTransitionResult> results = race(report(TaskEvent.Type.SUCCESS, running, "{\"ok\":1}",
                        null, false, null),
                report(TaskEvent.Type.FAILED, running, null, "failed", true, null));
        assertEquals(1, results.stream().filter(TaskTransitionResult::isApplied).count());
        assertEquals(1, results.stream().filter(result -> !result.isAccepted()).count());
        TaskData terminal = saved(initial);
        assertTrue(List.of("SUCCESS", "DEAD").contains(terminal.getStatus()));
        String aggregate = "DEAD".equals(terminal.getStatus()) ? "FAILED" : "SUCCESS";
        assertEquals(aggregate, attemptStatus(initial, 1));
        assertEquals(aggregate, store.runForTask(initial.getId()).getStatus());
        assertEquals(aggregate, store.runForTask(initial.getId()).getJobs().get(0).getStatus());
        assertEquals(3, terminal.getVersion());
        assertEquals(0, terminal.getRetryCount());
    }

    @Test
    void concurrentDispatchUsesOriginalReadyVersionAndCreatesOnePhysicalIdentity() throws Exception {
        TaskData task = task(create(0, 0, 0, null));
        List<TaskTransitionResult> results = race(
                TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH, task, "a", now, null),
                TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH, task, "b", now, null));
        assertEquals(1, results.stream().filter(TaskTransitionResult::isApplied).count());
        assertEquals(1, attempts(task));
        TaskData assigned = saved(task);
        assertEquals(1, assigned.getVersion());
        assertEquals(assigned.getWorkerId(), repository.find(task.getId(), 1).orElseThrow().getWorkerId());
    }

    @Test
    void successAndTimeoutRacePreservesFirstCommitAndRequiresActualStopAfterCancel() throws Exception {
        TaskData initial = task(create(2, 0, 100, null));
        TaskData running = begin(initial);
        List<TaskTransitionResult> results = race(
                report(TaskEvent.Type.SUCCESS, running, "{}", null, false, null),
                TaskEvent.local(TaskEvent.Type.REQUEST_TIMEOUT, running, "worker", now.plusMillis(100), null));
        assertEquals(1, results.stream().filter(TaskTransitionResult::isApplied).count());
        TaskData saved = saved(initial);
        if ("CANCEL_REQUESTED".equals(saved.getStatus())) {
            assertNull(saved.getFinishedTime());
            assertFalse(apply(store, report(TaskEvent.Type.SUCCESS, running, "{}", null,
                    false, null)).isAccepted());
            assertTrue(apply(store, report(TaskEvent.Type.STOPPED, running, null, null,
                    true, "TIMEOUT")).isApplied());
            assertEquals("TIMED_OUT", attemptStatus(initial, 1));
            assertEquals("DEAD", saved(initial).getStatus());
        } else {
            assertEquals("SUCCESS", saved.getStatus());
        }
        assertEquals(0, saved(initial).getRetryCount());
        assertEquals(now.plusMillis(100), saved(initial).getTimeoutAt());
    }

    @Test
    void unknownConvergesOnlyFromMatchingStartOrCommittedTimeoutEvidence() {
        for (boolean success : List.of(true, false)) {
            TaskData initial = task(create(1, 10, 0, null));
            TaskData running = begin(initial);
            assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.CONNECTION_UNKNOWN,
                    running, "worker", now.plusMillis(1), "lost")).isApplied());
            TaskData unknown = saved(initial);
            assertFalse(apply(store, report(TaskEvent.Type.STARTED, running, null, null,
                    false, null)).isAccepted());
            assertFalse(apply(store, TaskEvent.local(TaskEvent.Type.DISPATCH_ACK,
                    unknown, "worker", now, null)).isAccepted());
            assertFalse(apply(store, report(TaskEvent.Type.FAILED, running, null, "unconfirmed",
                    false, null)).isAccepted());
            assertEquals(unknown.getVersion(), saved(initial).getVersion());
            assertTrue(apply(store, report(success ? TaskEvent.Type.SUCCESS : TaskEvent.Type.FAILED,
                    running, success ? "{}" : null, success ? null : "confirmed", !success, null)).isApplied());
            assertEquals(success ? "SUCCESS" : "RETRY_WAIT", saved(initial).getStatus());
            assertEquals(success ? "SUCCESS" : "FAILED", attemptStatus(initial, 1));
        }
        TaskData queued = task(create(1, 0, 10, null));
        apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH, queued, "worker", now, null));
        TaskData dispatched = saved(queued);
        apply(store, TaskEvent.local(TaskEvent.Type.REQUEST_TIMEOUT, dispatched, "worker",
                now.plusMillis(10), null));
        TaskData cancelled = saved(queued);
        apply(store, TaskEvent.local(TaskEvent.Type.STOP_UNKNOWN, cancelled, "worker",
                now.plusMillis(20), "unconfirmed"));
        assertFalse(apply(store, report(TaskEvent.Type.SUCCESS, dispatched, "{}", null,
                false, null)).isAccepted());
        assertFalse(apply(store, report(TaskEvent.Type.STOPPED, dispatched, null, null,
                true, "USER")).isAccepted());
        assertTrue(apply(store, report(TaskEvent.Type.STOPPED, dispatched, null, null,
                true, "QUEUE_TIMEOUT")).isApplied());
        assertNull(repository.find(queued.getId(), 1).orElseThrow().getStartedTime());
        assertEquals("DEAD", saved(queued).getStatus());
        assertEquals(0, saved(queued).getRetryCount());
    }

    @Test
    void confirmedFailureRacingTimeoutCannotBypassCommittedCancellation() throws Exception {
        TaskData initial = task(create(0, 0, 100, null));
        TaskData running = begin(initial);
        List<TaskTransitionResult> results = race(
                report(TaskEvent.Type.FAILED, running, null, "business failed", true, null),
                TaskEvent.local(TaskEvent.Type.REQUEST_TIMEOUT, running, "worker", now.plusMillis(100), null));
        assertEquals(1, results.stream().filter(TaskTransitionResult::isApplied).count());
        TaskData current = saved(initial);
        if ("CANCEL_REQUESTED".equals(current.getStatus())) {
            assertEquals(AttemptStatus.CANCEL_REQUESTED, repository.find(initial.getId(), 1).orElseThrow().getStatus());
            assertFalse(apply(store, report(TaskEvent.Type.FAILED, running, null,
                    "business failed", true, null)).isAccepted());
            assertTrue(apply(store, report(TaskEvent.Type.STOPPED, running, null,
                    null, true, "TIMEOUT")).isApplied());
            assertEquals(AttemptStatus.TIMED_OUT, repository.find(initial.getId(), 1).orElseThrow().getStatus());
        } else {
            assertEquals("DEAD", current.getStatus());
            assertEquals(AttemptStatus.FAILED, repository.find(initial.getId(), 1).orElseThrow().getStatus());
            assertEquals("business failed", current.getErrorMessage());
        }
        assertEquals("FAILED", store.runForTask(initial.getId()).getStatus());
        assertEquals(0, saved(initial).getRetryCount());
    }

    @Test
    void retryCreationRacingOldResultKeepsNewIdentityAndOldHistory() throws Exception {
        TaskData initial = task(create(1, 10, 0, null));
        TaskData first = begin(initial);
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, first, null,
                "first failure", true, null)).isApplied());
        TaskData waiting = saved(initial);
        List<TaskTransitionResult> results = race(
                TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, waiting, "worker", now.plusMillis(11), null),
                report(TaskEvent.Type.SUCCESS, first, "{\"late\":true}", null, false, null));
        assertEquals(TransitionDisposition.APPLIED, results.get(0).getDisposition());
        assertEquals(TransitionDisposition.REJECTED, results.get(1).getDisposition());
        TaskData current = saved(initial);
        assertEquals(initial.getExecutionId(), current.getExecutionId());
        assertEquals(2, current.getCurrentAttemptNo());
        assertEquals("DISPATCHING", current.getStatus());
        assertEquals(1, current.getRetryCount());
        TaskAttempt history = repository.find(initial.getId(), 1).orElseThrow();
        assertEquals(AttemptStatus.FAILED, history.getStatus());
        assertEquals("first failure", history.getErrorMessage());
        assertNull(history.getResult());
        assertEquals(AttemptStatus.DISPATCHING, repository.find(initial.getId(), 2).orElseThrow().getStatus());
    }

    @Test
    void taskWriteFailureRollsBackAttemptTerminalWriteAndAllAggregates() {
        TaskData initial = task(create(0, 0, 0, null));
        TaskData running = begin(initial);
        jdbc.execute("ALTER TABLE ast_tasks ADD CONSTRAINT p2_m2_terminal_rollback CHECK "
                + "(id <> '" + initial.getId() + "' OR status <> 'SUCCESS')");
        try {
            assertThrows(RuntimeException.class, () -> apply(store, report(TaskEvent.Type.SUCCESS,
                    running, "{}", null, false, null)));
            assertEquals("RUNNING", saved(initial).getStatus());
            assertEquals(running.getVersion(), saved(initial).getVersion());
            TaskAttempt current = repository.find(initial.getId(), 1).orElseThrow();
            assertEquals(AttemptStatus.RUNNING, current.getStatus());
            assertNull(current.getResult());
            assertNull(current.getFinishedTime());
            assertEquals("RUNNING", store.runForTask(initial.getId()).getStatus());
        } finally {
            jdbc.execute("ALTER TABLE ast_tasks DROP CHECK p2_m2_terminal_rollback");
        }
    }

    @Test
    void manualRetryIsCasClaimedOnceAndKeepsHistoryAcrossNewDeadline() throws Exception {
        TaskData initial = task(create(0, 0, 100, null));
        TaskData running = begin(initial);
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, running, null, "failed", true, null)).isApplied());
        TaskData dead = saved(initial);
        assertEquals("DEAD", dead.getStatus());
        assertEquals(now, dead.getDeadAt());
        TaskEvent manual = TaskEvent.manualRetry(dead, dead.getVersion(), now.plusMillis(500), "repaired", "operator");
        List<TaskTransitionResult> results = race(manual, manual);
        assertEquals(1, results.stream().filter(TaskTransitionResult::isApplied).count());
        TaskData ready = saved(initial);
        assertEquals("READY", ready.getStatus());
        assertEquals(dead.getExecutionId(), ready.getExecutionId());
        assertEquals(now.plusMillis(600), ready.getTimeoutAt());
        assertNull(ready.getDeadAt());
        assertEquals(dead.getRetryCount(), ready.getRetryCount());
        assertEquals(1, ready.getLastFencingToken());
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_manual_retries WHERE task_id=?", Integer.class, dead.getId()));
        assertFalse(apply(store, report(TaskEvent.Type.SUCCESS, running, "{}", null, true, null)).isAccepted());
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH, ready, "worker", now.plusMillis(501), null)).isApplied());
        TaskData next = saved(initial);
        assertEquals(2, next.getCurrentAttemptNo());
        assertEquals(2, next.getLastFencingToken());
        assertEquals(List.of(1L, 2L), repository.listByTask(dead.getId()).stream()
                .map(TaskAttempt::getFencingToken).toList());
        assertEquals(2, jdbc.queryForObject("SELECT attempt_no FROM ast_task_manual_retries WHERE task_id=?", Integer.class, dead.getId()));
        assertEquals("FAILED", repository.find(dead.getId(), 1).orElseThrow().getStatus().name());
    }

    @Test
    void manualAcceptanceRollsBackItsAuditAndAggregateWhenTaskCasCannotPersist() {
        TaskData initial = task(create(0, 0, 0, null));
        TaskData running = begin(initial);
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, running, null, "failed", true, null)).isApplied());
        TaskData dead = saved(initial);
        jdbc.execute("ALTER TABLE ast_tasks ADD CONSTRAINT p2_m5_manual_rollback CHECK "
                + "(id <> '" + dead.getId() + "' OR status <> 'READY')");
        try {
            assertThrows(RuntimeException.class, () -> apply(store, TaskEvent.manualRetry(dead,
                    dead.getVersion(), now.plusMillis(1), "repair", null)));
            assertEquals(dead.getVersion(), saved(initial).getVersion());
            assertEquals("DEAD", saved(initial).getStatus());
            assertEquals("FAILED", store.runForTask(dead.getId()).getStatus());
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_manual_retries WHERE task_id=?", Integer.class, dead.getId()));
        } finally {
            jdbc.execute("ALTER TABLE ast_tasks DROP CHECK p2_m5_manual_rollback");
        }
    }

    @Test
    void manualRetryRefusesDrainingAndUnsettledSiblingWithoutWritingAudit() {
        RunData run = create(0, 0, 0, List.of("worker", "z-sibling"));
        TaskData first = task(run);
        TaskData running = begin(first);
        assertTrue(apply(store, report(TaskEvent.Type.FAILED, running, null, "failed", true, null)).isApplied());
        TaskData dead = saved(first);
        assertEquals("DEAD", dead.getStatus());
        TaskEvent manual = TaskEvent.manualRetry(dead, dead.getVersion(), now.plusMillis(1), "repair", null);
        assertFalse(apply(store, manual).isApplied(), "READY sibling prevents reopening a live Run");
        TaskData sibling = run.getJobs().get(0).getTasks().get(1);
        assertTrue(TaskEvents.assign(store, sibling.getId(), "z-sibling", now));
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.CONNECTION_UNKNOWN,
                TaskEvents.snapshot(store, sibling.getId()), "z-sibling", now, "lost")).isApplied());
        assertFalse(apply(store, manual).isApplied(), "UNKNOWN sibling remains frozen");
        int bucket = run.getBucketId();
        jdbc.update("UPDATE ast_buckets SET state='DRAINING' WHERE id=?", bucket);
        try {
            TaskTransitionResult rejected = apply(store, manual);
            assertEquals(TransitionDisposition.REJECTED, rejected.getDisposition());
            assertEquals("BROKER_FENCED", rejected.getRejectionCode());
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_manual_retries WHERE task_id=?", Integer.class, dead.getId()));
            assertEquals(dead.getVersion(), saved(first).getVersion());
        } finally {
            jdbc.update("UPDATE ast_buckets SET state='ACTIVE' WHERE id=?", bucket);
        }
    }

    @Test
    void concurrentManualRecoveryOfDifferentDeadTargetsAdmitsOnlyOneForTheRun() throws Exception {
        RunData run = create(0, 0, 0, List.of("worker", "z-sibling"));
        for (TaskData child : run.getJobs().get(0).getTasks()) {
            assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.ROUTING_FAILED,
                    child, null, now, "no capacity")).isApplied());
        }
        List<TaskData> dead = store.getRun(run.getId()).getJobs().get(0).getTasks();
        BucketWriteScope scope = store.getRun(run.getId()).getScope();
        TaskEvent first = TaskEvent.manualRetry(dead.get(0), dead.get(0).getVersion(), now, "repair first", null)
                .withScope(scope);
        TaskEvent second = TaskEvent.manualRetry(dead.get(1), dead.get(1).getVersion(), now, "repair second", null)
                .withScope(scope);
        var pool = Executors.newFixedThreadPool(2);
        List<TaskTransitionResult> results;
        try (var connection = jdbc.getDataSource().getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement("SELECT id FROM ast_buckets WHERE id=? FOR UPDATE")) {
                statement.setInt(1, scope.getBucketId());
                statement.executeQuery().close();
            }
            CountDownLatch started = new CountDownLatch(2);
            var one = pool.submit(() -> { started.countDown(); return store.applyTaskEvent(first); });
            var two = pool.submit(() -> { started.countDown(); return store.applyTaskEvent(second); });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertThrows(java.util.concurrent.TimeoutException.class, () -> one.get(200, TimeUnit.MILLISECONDS));
            assertThrows(java.util.concurrent.TimeoutException.class, () -> two.get(200, TimeUnit.MILLISECONDS));
            connection.commit();
            results = List.of(one.get(10, TimeUnit.SECONDS), two.get(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(1, results.stream().filter(TaskTransitionResult::isApplied).count());
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_manual_retries m "
                + "JOIN ast_tasks t ON t.id=m.task_id JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id=?",
                Integer.class, run.getId()));
        assertEquals(1, store.getRun(run.getId()).getJobs().get(0).getTasks().stream()
                .filter(child -> "READY".equals(child.getStatus())).count());
    }

    @Test
    void repeatedHumanRequestsPreserveUnassignedAuditInsteadOfBindingItToLaterAttempt() {
        TaskData initial = task(create(0, 0, 0, null));
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.ROUTING_FAILED,
                initial, null, now, "no worker")).isApplied());
        TaskData dead = saved(initial);
        assertTrue(apply(store, TaskEvent.manualRetry(dead, dead.getVersion(), now, "first", null)).isApplied());
        TaskData ready = saved(initial);
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.ROUTING_FAILED,
                ready, null, now, "still no worker")).isApplied());
        TaskData again = saved(initial);
        assertEquals("DEAD", again.getStatus());
        assertTrue(apply(store, TaskEvent.manualRetry(again, again.getVersion(), now, "second", null)).isApplied());
        assertTrue(TaskEvents.assign(store, initial.getId(), "worker", now));
        List<Integer> numbers = jdbc.query("SELECT attempt_no FROM ast_task_manual_retries WHERE task_id=? "
                + "ORDER BY source_version", (rs, row) -> rs.getObject(1, Integer.class), initial.getId());
        assertEquals(2, numbers.size());
        assertNull(numbers.get(0));
        assertEquals(1, numbers.get(1));
        assertEquals(initial.getExecutionId(), saved(initial).getExecutionId());
    }

    private TaskData begin(TaskData task) {
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH,
                task, "worker", now, null)).isApplied());
        TaskData assigned = saved(task);
        assertTrue(apply(store, report(TaskEvent.Type.STARTED, assigned, null, null,
                false, null)).isApplied());
        return saved(task);
    }

    private TaskTransitionResult apply(JdbcTaskStore target, TaskEvent event) {
        if (event.getScope() == null) {
            BucketWriteScope scope = target.runForTask(event.getTaskId()).getScope();
            if (scope != null) {
                event = event.withScope(scope);
            }
        }
        return target.applyTaskEvent(event);
    }

    private TaskEvent report(TaskEvent.Type type, TaskData identity, String result, String error,
                             boolean executionStopped, String stopReason) {
        return TaskEvent.report(type, identity.getId(), identity.getJobId(), identity.getExecutionId(),
                identity.getCurrentAttemptNo(), Math.max(1, identity.getLastFencingToken()), identity.getWorkerId(), now, result, error, null,
                executionStopped, stopReason);
    }

    private List<TaskTransitionResult> race(TaskEvent left, TaskEvent right) throws Exception {
        TaskEvent capturedLeft = left.withScope(store.runForTask(left.getTaskId()).getScope());
        TaskEvent capturedRight = right.withScope(store.runForTask(right.getTaskId()).getScope());
        var pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var first = pool.submit(() -> {
                start.await();
                return apply(store, capturedLeft);
            });
            var second = pool.submit(() -> {
                start.await();
                return apply(store, capturedRight);
            });
            start.countDown();
            return List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @BeforeEach
    void database() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        schemaAdmin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        schemaName = "p4_legacy_" + UUID.randomUUID().toString().replace("-", "");
        schemaAdmin.execute("CREATE DATABASE " + schemaName + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        int query = url.indexOf('?');
        String base = query < 0 ? url : url.substring(0, query);
        String suffix = query < 0 ? "" : url.substring(query);
        var source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1)
                + schemaName + suffix, user, password);
        Flyway.configure().dataSource(source).load().migrate();
        broker = new TestBrokerResources(source, "test-broker", List.of("test-broker"));
        jdbc = new JdbcTemplate(source);
        store = broker.newTaskStore();
        repository = new TaskAttemptRepository(source);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
    }

    @AfterEach
    void cleanupOwnRows() {
        if (broker != null) {
            broker.close();
        }
        for (String trigger : triggers) {
            jdbc.update("DELETE m FROM ast_task_manual_retries m JOIN ast_tasks t ON t.id=m.task_id "
                    + "JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", trigger);
            if (jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables "
                    + "WHERE table_schema=DATABASE() AND table_name='ast_task_attempts'", Integer.class) > 0) {
                jdbc.update("DELETE a FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id "
                        + "JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", trigger);
            }
            jdbc.update("DELETE t FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                    + "JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", trigger);
            jdbc.update("DELETE j FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", trigger);
            jdbc.update("DELETE FROM ast_runs WHERE trigger_id=?", trigger);
            jdbc.update("DELETE o FROM ast_occurrences o JOIN ast_schedules s ON s.id=o.schedule_id WHERE s.trigger_id=?", trigger);
            jdbc.update("DELETE FROM ast_schedules WHERE trigger_id=?", trigger);
            jdbc.update("DELETE FROM ast_trigger_revisions WHERE trigger_id=?", trigger);
            jdbc.update("DELETE FROM ast_triggers WHERE id=?", trigger);
        }
        if (schemaAdmin != null && schemaName != null) {
            schemaAdmin.execute("DROP DATABASE " + schemaName);
        }
    }

    @Test
    void invalidWorkerCannotCreateUnreadableHistory() {
        TaskData task = task(create(0, 0, 0, null));
        assertThrows(IllegalArgumentException.class, () -> TaskEvents.assign(store, task.getId(), " ", now));
        assertEquals(0, attempts(task));
        assertEquals(0, number(task));
    }

    @Test
    void unknownEntrypointsAndRestartKeepCurrentHistoryUnfinished() {
        TaskData uncertain = task(create(1, 0, 0, null));
        TaskEvents.assign(store, uncertain.getId(), "worker", now);
        TaskEvents.acknowledge(store, uncertain.getId(), now.plusMillis(1));
        assertEquals("DISPATCHED", attemptStatus(uncertain, 1));
        TaskEvents.uncertain(store, uncertain.getId(), "ack uncertain", now.plusMillis(2));

        TaskData cancellation = task(create(1, 0, 50, null));
        TaskEvents.assign(store, cancellation.getId(), "worker", now);
        TaskEvents.requestCancellation(store, cancellation.getId(), now.plusMillis(50));
        TaskEvents.markCancellationUnknown(store, cancellation.getId(), "stop unconfirmed", now.plusMillis(100));

        TaskData restart = task(create(1, 0, 0, null));
        TaskEvents.assign(store, restart.getId(), "worker", now);
        TaskEvents.started(store, restart.getId(), restart.getJobId(), "worker", now.plusMillis(1));
        TaskEvents.recoverUnconfirmedTasks(store, now.plusMillis(101));
        for (TaskData task : List.of(uncertain, cancellation, restart)) {
            assertEquals("UNKNOWN", saved(task).getStatus());
            TaskAttempt attempt = repository.find(task.getId(), 1).orElseThrow();
            assertEquals(AttemptStatus.UNKNOWN, attempt.getStatus());
            assertNull(attempt.getFinishedTime());
        }
        assertNotNull(repository.find(cancellation.getId(), 1).orElseThrow().getCancelRequestedAt());
    }

    @Test
    void logicalCreationHasIndependentIdentityButNoAttemptUntilWorkerAssignment() {
        TaskData first = task(create(2, 100, 10000, null));
        TaskData second = task(create(0, 0, 0, null));
        String execution = execution(first);
        assertNotEquals(first.getId(), execution);
        assertNotEquals(first.getJobId(), execution);
        assertNotEquals(execution, execution(second));
        assertEquals(UUID.fromString(execution).toString(), execution);
        assertEquals(0, number(first));
        assertEquals(0, attempts(first));
        assertTrue(TaskEvents.assign(store, first.getId(), "worker-a", now));
        assertEquals(1, number(first));
        assertEquals("DISPATCHING", attemptStatus(first, 1));
        assertEquals(execution, execution(first));
        assertEquals(execution, saved(first).getExecutionId());
        assertEquals(1, saved(first).getCurrentAttemptNo());
        TaskAttempt attempt = repository.find(first.getId(), 1).orElseThrow();
        assertEquals("worker-a", attempt.getWorkerId());
        assertNotNull(attempt.getDispatchedTime());
        assertEquals(attempt.getDispatchedTime().plusSeconds(30), attempt.getLeaseExpireAt());
        assertEquals(1L, attempt.getFencingToken());
        assertEquals(AttemptStatus.DISPATCHING, attempt.getStatus());
        assertTrue(repository.find(first.getId(), 2).isEmpty());
        assertThrows(IllegalStateException.class, () -> repository.insert(new AttemptStateMachine()
                .prepare(second, "worker", now, UUID.randomUUID().toString()), 1L));
    }

    @Test
    void retriesKeepIdentityAndOldFactsWhileNewAttemptNumbersIncrease() {
        RunData run = create(1, 100, 10000, null);
        TaskData task = task(run);
        String execution = execution(task);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker-a", now));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker-a", now.plusMillis(1)));
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker-a", false,
                null, "first error", "first stack", now.plusMillis(2)));
        assertEquals("FAILED", attemptStatus(task, 1));
        assertEquals("RETRY_WAIT", saved(task).getStatus());
        Long version = version(task);
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker-a", false,
                null, "first error", "first stack", now.plusMillis(3)));
        assertEquals(version, version(task));
        assertEquals(1, saved(task).getRetryCount());
        TaskEvents.dueRetryRuns(store, now.plusMillis(102), 10);
        assertEquals(1, number(task));
        assertEquals("first error", jdbc.queryForObject("SELECT error_message FROM ast_task_attempts "
                + "WHERE task_id=? AND attempt_no=1", String.class, task.getId()));
        assertTrue(TaskEvents.assign(store, task.getId(), "worker-b", now.plusMillis(103)));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker-b", now.plusMillis(104)));
        TaskEvents.acknowledge(store, task.getId(), now.plusMillis(105));
        assertEquals("RUNNING", attemptStatus(task, 2));
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker-b", true,
                "{\"ok\":true}", null, null, now.plusMillis(106)));
        assertEquals(2, attempts(task));
        assertEquals(2, number(task));
        assertEquals(execution, execution(task));
        assertEquals(now.plusMillis(10000), saved(task).getTimeoutAt());
        assertEquals("SUCCESS", attemptStatus(task, 2));
        List<TaskAttempt> history = repository.listByTask(task.getId());
        assertEquals(List.of(1, 2), history.stream().map(TaskAttempt::getAttemptNo).toList());
        assertEquals("first stack", history.get(0).getErrorStackTrace());
        assertEquals(now.plusMillis(2), history.get(0).getFinishedTime());
        assertNotNull(history.get(1).getResult());
        assertEquals("worker-a", jdbc.queryForObject("SELECT worker_id FROM ast_task_attempts "
                + "WHERE task_id=? AND attempt_no=1", String.class, task.getId()));
        version = version(task);
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker-b", true,
                "{\"ok\":true}", null, null, now.plusMillis(107)));
        assertEquals(version, version(task));
        TaskData terminal = saved(task);
        assertThrows(IllegalStateException.class, () -> transaction.executeWithoutResult(status ->
                repository.save(repository.find(terminal.getId(), 2).orElseThrow(),
                        repository.find(terminal.getId(), 2).orElseThrow())));
        assertEquals(AttemptStatus.SUCCESS, repository.find(task.getId(), 2).orElseThrow().getStatus());
    }

    @Test
    void routingFailureConsumesBudgetWithoutInventingAttempt() {
        TaskData task = task(create(2, 10, 0, null));
        TaskEvents.reject(store, task.getId(), "no eligible worker", now);
        assertEquals(1, saved(task).getRetryCount());
        assertEquals(0, number(task));
        assertEquals(0, attempts(task));
        TaskEvents.dueRetryRuns(store, now.plusMillis(10), 10);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", now.plusMillis(11)));
        assertEquals(1, number(task));
    }

    @Test
    void concurrentAssignmentCreatesExactlyOneAttemptAndRollbackLeavesNoPartialHistory() throws Exception {
        TaskData task = task(create(0, 0, 0, null));
        var pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var left = pool.submit(() -> {
                start.await();
                return TaskEvents.assign(store, task.getId(), "a", now);
            });
            var right = pool.submit(() -> {
                start.await();
                return TaskEvents.assign(store, task.getId(), "b", now);
            });
            start.countDown();
            assertNotEquals(left.get(5, TimeUnit.SECONDS), right.get(5, TimeUnit.SECONDS));
            assertEquals(1, attempts(task));
            assertEquals(1, number(task));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
        TaskData rollback = task(create(0, 0, 0, null));
        String tooLongWorker = "w".repeat(129);
        assertThrows(RuntimeException.class, () -> TaskEvents.assign(store, rollback.getId(), tooLongWorker, now));
        assertEquals("READY", saved(rollback).getStatus());
        assertEquals(0, number(rollback));
        assertEquals(0, attempts(rollback));
        jdbc.execute("ALTER TABLE ast_tasks ADD CONSTRAINT p2_m1_assignment_failure CHECK "
                + "(id <> '" + rollback.getId() + "' OR status <> 'DISPATCHING')");
        try {
            assertThrows(RuntimeException.class, () -> TaskEvents.assign(store, rollback.getId(), "valid-worker", now));
            assertEquals("READY", saved(rollback).getStatus());
            assertEquals(0, number(rollback));
            assertEquals(0, attempts(rollback));
            assertEquals(0L, version(rollback));
        } finally {
            jdbc.execute("ALTER TABLE ast_tasks DROP CHECK p2_m1_assignment_failure");
        }
    }

    @Test
    void timeoutRequiresActualStopAndUnknownRemainsFrozen() {
        TaskData task = task(create(2, 0, 100, null));
        TaskEvents.assign(store, task.getId(), "worker", now);
        TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now.plusMillis(1));
        TaskEvents.requestCancellation(store, task.getId(), now.plusMillis(100));
        assertEquals("CANCEL_REQUESTED", attemptStatus(task, 1));
        assertNull(jdbc.queryForObject("SELECT finished_at_ms FROM ast_task_attempts WHERE task_id=?",
                Long.class, task.getId()));
        assertTrue(TaskEvents.stopped(store, task.getId(), task.getJobId(), "worker", now.plusMillis(101)));
        assertEquals("TIMED_OUT", attemptStatus(task, 1));
        assertEquals("DEAD", saved(task).getStatus());
        assertEquals(0, saved(task).getRetryCount());

        TaskData unknown = task(create(1, 0, 0, null));
        TaskEvents.assign(store, unknown.getId(), "worker", now);
        TaskEvents.disconnected(store, unknown.getId(), "connection lost", now.plusMillis(1));
        assertEquals("UNKNOWN", attemptStatus(unknown, 1));
        assertFalse(TaskEvents.finish(store, unknown.getId(), unknown.getJobId(), "worker", false,
                null, "late", null, now.plusMillis(2)));
        assertFalse(TaskEvents.assign(store, unknown.getId(), "other", now.plusMillis(3)));
        assertEquals(1, attempts(unknown));
    }

    @Test
    void unassignedExpiryDoesNotRewriteAnEarlierFailedAttempt() {
        TaskData task = task(create(1, 100, 50, null));
        TaskEvents.assign(store, task.getId(), "worker", now);
        TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now);
        TaskEvents.finish(store, task.getId(), task.getJobId(), "worker", false, null, "original", "stack", now.plusMillis(1));
        TaskEvents.expireBeforeExecution(store, task.getId(), now.plusMillis(50));
        assertEquals("DEAD", saved(task).getStatus());
        assertEquals("FAILED", attemptStatus(task, 1));
        assertEquals("original", jdbc.queryForObject("SELECT error_message FROM ast_task_attempts WHERE task_id=?",
                String.class, task.getId()));
        assertEquals(now.plusMillis(1).toEpochMilli(), jdbc.queryForObject(
                "SELECT finished_at_ms FROM ast_task_attempts WHERE task_id=?", Long.class, task.getId()));
    }

    @Test
    void broadcastTargetsHaveIndependentLogicalIdentitiesAndAttemptHistories() {
        RunData run = create(1, 10, 0, List.of("worker-a", "worker-b"));
        List<TaskData> tasks = run.getJobs().get(0).getTasks();
        TaskData first = tasks.get(0);
        TaskData second = tasks.get(1);
        assertNotEquals(execution(first), execution(second));
        for (TaskData task : tasks) {
            TaskEvents.assign(store, task.getId(), task.getTargetWorkerId(), now);
            TaskEvents.started(store, task.getId(), task.getJobId(), task.getTargetWorkerId(), now);
        }
        TaskEvents.finish(store, first.getId(), first.getJobId(), first.getTargetWorkerId(), false, null, "retry", null, now);
        TaskEvents.finish(store, second.getId(), second.getJobId(), second.getTargetWorkerId(), true, "{}", null, null, now);
        TaskEvents.dueRetryRuns(store, now.plusMillis(10), 10);
        TaskEvents.assign(store, first.getId(), first.getTargetWorkerId(), now.plusMillis(11));
        assertEquals(2, attempts(first));
        assertEquals(1, attempts(second));
        assertEquals(List.of(1L, 2L), repository.listByTask(first.getId()).stream()
                .map(TaskAttempt::getFencingToken).toList());
        assertEquals(1L, repository.find(second.getId(), 1).orElseThrow().getFencingToken());
        assertEquals("SUCCESS", attemptStatus(second, 1));
        assertNotEquals("SUCCESS", store.getRun(run.getId()).getStatus());
    }

    private RunData create(int maxRetry, long interval, long timeout, List<String> targets) {
        return createConfigured("{\"timeoutMillis\":" + timeout + ",\"retry\":{\"maxRetry\":" + maxRetry
                + ",\"retryIntervalMillis\":" + interval + "}}", targets);
    }

    private RunData createConfigured(String configuration, List<String> targets) {
        String id = store.createTrigger("p2-m1-" + UUID.randomUUID(), now);
        triggers.add(id);
        store.saveDraft(id, configuration, now);
        store.publish(id, ignored -> {}, now);
        store.setEnabled(id, true, now);
        return store.createRun(id, now, ignored -> targets);
    }

    private TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private TaskData saved(TaskData task) {
        return task(store.runForTask(task.getId()));
    }

    private String execution(TaskData task) {
        return jdbc.queryForObject("SELECT execution_id FROM ast_tasks WHERE id=?", String.class, task.getId());
    }

    private int number(TaskData task) {
        return jdbc.queryForObject("SELECT current_attempt_no FROM ast_tasks WHERE id=?", Integer.class, task.getId());
    }

    private int attempts(TaskData task) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts WHERE task_id=?", Integer.class, task.getId());
    }

    private Long version(TaskData task) {
        return jdbc.queryForObject("SELECT version FROM ast_tasks WHERE id=?", Long.class, task.getId());
    }

    private String attemptStatus(TaskData task, int number) {
        return jdbc.queryForObject("SELECT status FROM ast_task_attempts WHERE task_id=? AND attempt_no=?",
                String.class, task.getId(), number);
    }
}
