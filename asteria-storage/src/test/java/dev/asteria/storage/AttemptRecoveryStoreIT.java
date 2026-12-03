package dev.asteria.storage;

import dev.asteria.common.json.Json;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class AttemptRecoveryStoreIT {
    private TaskTransitionResult apply(JdbcTaskStore target, TaskEvent event) {
        if (event.getScope() == null) {
            BucketWriteScope scope = target.runForTask(event.getTaskId()).getScope();
            if (scope != null) {
                event = event.withScope(scope);
            }
        }
        return target.applyTaskEvent(event);
    }

    private LeaseRenewalResult renew(JdbcTaskStore target, LeaseRenewal request) {
        return target.renewLease(request, target.runForTask(request.getTaskId()).getScope());
    }

    private String schema;
    private JdbcTemplate admin;
    private JdbcTemplate jdbc;
    private ObservingDataSource source;
    private JdbcTaskStore store;
    private TestBrokerResources broker;
    private TaskAttemptRepository attempts;

    @BeforeEach
    void prepare() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "Real MySQL URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        schema = "p3m3_recovery_" + UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema);
        int query = url.indexOf('?');
        String base = query < 0 ? url : url.substring(0, query);
        source = new ObservingDataSource(base.substring(0, base.lastIndexOf('/') + 1) + schema
                + (query < 0 ? "" : url.substring(query)), user, password);
        jdbc = new JdbcTemplate(source);
        Flyway.configure().dataSource(source).load().migrate();
        broker = new TestBrokerResources(source, "broker", List.of("broker"));
        store = broker.newTaskStore(Duration.ofSeconds(30));
        attempts = new TaskAttemptRepository(source);
    }

    @AfterEach
    void clean() {
        if (broker != null) {
            broker.close();
        }
        if (admin != null && schema != null) {
            admin.execute("DROP DATABASE " + schema);
        }
    }

    @Test
    void recoversAllLeasedUnfinishedStatesAndDoesNotInventLegacyLeases() {
        for (String state : List.of("DISPATCHING", "DISPATCHED", "RUNNING", "CANCEL_REQUESTED", "UNKNOWN")) {
            TaskData task = running(1);
            jdbc.update("UPDATE ast_tasks SET status=? WHERE id=?", state, task.getId());
            jdbc.update("UPDATE ast_task_attempts SET status=? WHERE task_id=?", state, task.getId());
            expire(task);
            var candidates = store.expiredAttempts(10);
            assertEquals(1, candidates.size());
            assertTrue(apply(store, candidates.get(0).getEvent()).isApplied());
            assertEquals("RETRY_WAIT", saved(task).getStatus());
            assertEquals(AttemptStatus.LOST, current(task).getStatus());
            assertEquals(2, saved(task).getLastFencingToken());
            assertEquals(1, saved(task).getRetryCount());
            assertTrue(store.expiredAttempts(10).isEmpty());
            assertFalse(apply(store, candidates.get(0).getEvent()).isApplied());
        }
        TaskData legacy = running(1);
        jdbc.update("UPDATE ast_tasks SET status='UNKNOWN',last_fencing_token=0 WHERE id=?", legacy.getId());
        jdbc.update("UPDATE ast_task_attempts SET status='UNKNOWN',fencing_token=NULL,lease_expire_at_ms=NULL WHERE task_id=?", legacy.getId());
        assertTrue(store.expiredAttempts(100).isEmpty());
        assertEquals("UNKNOWN", saved(legacy).getStatus());
    }

    @Test
    void twoConnectionsRevokeOnceThenTwoRetryClaimsAllocateOnlyOneNewAttempt() throws Exception {
        TaskData task = running(2);
        expire(task);
        TaskEvent event = store.expiredAttempts(10).get(0).getEvent();
        var other = broker.newTaskStore(Duration.ofSeconds(30));
        var pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var a = pool.submit(() -> { start.await(); return apply(store, event); });
            var b = pool.submit(() -> { start.await(); return apply(other, event); });
            start.countDown();
            assertEquals(1, List.of(a.get(5, TimeUnit.SECONDS), b.get(5, TimeUnit.SECONDS))
                    .stream().filter(TaskTransitionResult::isApplied).count());
            TaskData due = saved(task);
            TaskEvent claim = TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, due, "worker-2", Instant.now(), null);
            CountDownLatch claims = new CountDownLatch(1);
            var c = pool.submit(() -> { claims.await(); return apply(store, claim); });
            var d = pool.submit(() -> { claims.await(); return apply(other, claim); });
            claims.countDown();
            assertEquals(1, List.of(c.get(5, TimeUnit.SECONDS), d.get(5, TimeUnit.SECONDS))
                    .stream().filter(TaskTransitionResult::isApplied).count());
            TaskData second = saved(task);
            assertEquals(2, second.getCurrentAttemptNo());
            assertEquals(3, second.getLastFencingToken());
            assertEquals(task.getExecutionId(), second.getExecutionId());
            assertEquals(2, attempts.listByTask(task.getId()).size());
            assertEquals(AttemptStatus.LOST, attempts.find(task.getId(), 1).orElseThrow().getStatus());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void lostHistoryAndRetryBudgetStayFrozenUnderLateReportsAndRepeatedLosses() {
        TaskData task = running(1);
        expire(task);
        assertTrue(apply(store, store.expiredAttempts(10).get(0).getEvent()).isApplied());
        String history = Json.write(current(task));
        assertRejectedSuccess(task);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", Instant.now()));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", Instant.now()));
        assertRejectedSuccess(task);
        TaskData next = saved(task);
        expire(next);
        assertTrue(apply(store, store.expiredAttempts(10).get(0).getEvent()).isApplied());
        assertEquals("DEAD", saved(task).getStatus());
        assertEquals("FAILED", store.runForTask(task.getId()).getStatus());
        assertEquals(List.of(AttemptStatus.LOST, AttemptStatus.LOST), attempts.listByTask(task.getId())
                .stream().map(TaskAttempt::getStatus).toList());
        assertEquals(history, Json.write(attempts.find(task.getId(), 1).orElseThrow()));
        assertTrue(apply(store, TaskEvent.manualRetry(saved(task), saved(task).getVersion(),
                Instant.now(), "recover LOST history", null)).isApplied());
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", Instant.now()));
        assertEquals(3, saved(task).getCurrentAttemptNo());
        assertEquals(5, saved(task).getLastFencingToken());
    }

    @Test
    void expiredResultsRejectBeforeScanAndCompletedDuplicatesStayReadOnly() {
        TaskData expired = running(0);
        expire(expired);
        assertRejectedSuccess(expired);
        assertEquals("RUNNING", saved(expired).getStatus());
        TaskData completed = running(0);
        assertTrue(success(completed).isApplied());
        String before = Json.write(store.runForTask(completed.getId()));
        expire(completed);
        assertEquals(TransitionDisposition.DUPLICATE, success(completed).getDisposition());
        assertEquals(before, Json.write(store.runForTask(completed.getId())));
    }

    @Test
    void validCurrentLeaseStillRejectsWrongTokenForEveryWorkerEventWithoutAnyWrites() {
        for (TaskEvent.Type type : List.of(TaskEvent.Type.STARTED, TaskEvent.Type.SUCCESS,
                TaskEvent.Type.FAILED, TaskEvent.Type.STOPPED)) {
            TaskData original = running(1);
            String state = type == TaskEvent.Type.STARTED ? "DISPATCHED"
                    : type == TaskEvent.Type.STOPPED ? "CANCEL_REQUESTED" : "RUNNING";
            jdbc.update("UPDATE ast_tasks SET status=?,cancel_requested_at_ms=? WHERE id=?", state,
                    type == TaskEvent.Type.STOPPED ? 1 : null, original.getId());
            jdbc.update("UPDATE ast_task_attempts SET status=?,cancel_requested_at_ms=? WHERE task_id=?", state,
                    type == TaskEvent.Type.STOPPED ? 1 : null, original.getId());
            TaskData task = saved(original);
            String runBefore = Json.write(store.runForTask(task.getId()));
            String attemptsBefore = Json.write(attempts.listByTask(task.getId()));
            var rejected = apply(store, TaskEvent.report(type, task.getId(), task.getJobId(), task.getExecutionId(),
                    task.getCurrentAttemptNo(), 99L, "worker", Instant.now(), type == TaskEvent.Type.SUCCESS ? "{}" : null,
                    type == TaskEvent.Type.FAILED ? "failure" : null, null, true, "TIMEOUT"));
            assertEquals("STALE_ATTEMPT", rejected.getRejectionCode());
            assertEquals(TransitionDisposition.REJECTED, rejected.getDisposition());
            assertEquals(runBefore, Json.write(store.runForTask(task.getId())));
            assertEquals(attemptsBefore, Json.write(attempts.listByTask(task.getId())));
        }
    }

    @Test
    void renewalExplainsStaleAuthorizationAndExpiredLeaseWithoutWriting() {
        TaskData task = running(1);
        String before = Json.write(store.runForTask(task.getId()));
        assertEquals("STALE_ATTEMPT", renew(store, new LeaseRenewal(task.getId(), task.getJobId(),
                task.getExecutionId(), 1, "worker", 99, 1)).getRejectionCode());
        assertEquals(before, Json.write(store.runForTask(task.getId())));
        expire(task);
        assertEquals("LEASE_EXPIRED", renew(store, new LeaseRenewal(task.getId(), task.getJobId(),
                task.getExecutionId(), 1, "worker", 1, 1)).getRejectionCode());
        assertEquals("LEASE_EXPIRED", success(task).getRejectionCode());
        assertEquals(0, current(task).getLeaseRenewSeq());
    }

    @Test
    void staleRecoverySnapshotCannotOverrideRenewalAndFailedTaskWriteRollsBackLost() {
        TaskData task = running(1);
        TaskAttempt before = current(task);
        TaskEvent stale = TaskEvent.leaseExpired(task, before, Instant.now());
        assertEquals(TransitionDisposition.APPLIED, renew(store, new LeaseRenewal(task.getId(), task.getJobId(),
                task.getExecutionId(), 1, "worker", 1, 1)).getDisposition());
        expire(task);
        assertFalse(apply(store, stale).isApplied());
        TaskEvent fresh = store.expiredAttempts(10).get(0).getEvent();
        jdbc.execute("ALTER TABLE ast_tasks ADD CONSTRAINT forbid_recovery CHECK (status<>'RETRY_WAIT')");
        assertThrows(org.springframework.dao.DataAccessException.class, () -> apply(store, fresh));
        assertEquals("RUNNING", saved(task).getStatus());
        assertEquals(AttemptStatus.RUNNING, current(task).getStatus());
        assertEquals(1, saved(task).getLastFencingToken());
        assertEquals(0, saved(task).getRetryCount());
    }

    @Test
    void ownerIdentityAndDrainingGatesRemainEffective() {
        TaskData task = running(0);
        expire(task);
        assertTrue(new JdbcTaskStore(source, "other").expiredAttempts(10).isEmpty());
        store.permitWhile(() -> false);
        assertTrue(store.expiredAttempts(10).isEmpty());
        store.permitWhile(() -> true);
        var event = store.expiredAttempts(10).get(0).getEvent();
        jdbc.update("UPDATE ast_buckets SET state='DRAINING' WHERE id=?", store.runForTask(task.getId()).getBucketId());
        assertTrue(apply(store, event).isApplied());
        assertEquals("DEAD", saved(task).getStatus());
    }

    @Test
    void expiredStartFailureStopAndAckUseDatabaseTimeRatherThanReportedTime() {
        for (TaskEvent.Type type : List.of(TaskEvent.Type.STARTED, TaskEvent.Type.FAILED,
                TaskEvent.Type.STOPPED, TaskEvent.Type.DISPATCH_ACK)) {
            TaskData task = running(1);
            String state = type == TaskEvent.Type.STARTED || type == TaskEvent.Type.DISPATCH_ACK
                    ? "DISPATCHING" : type == TaskEvent.Type.STOPPED ? "CANCEL_REQUESTED" : "RUNNING";
            jdbc.update("UPDATE ast_tasks SET status=?,cancel_requested_at_ms=? WHERE id=?", state,
                    type == TaskEvent.Type.STOPPED ? 1 : null, task.getId());
            jdbc.update("UPDATE ast_task_attempts SET status=?,cancel_requested_at_ms=? WHERE task_id=?", state,
                    type == TaskEvent.Type.STOPPED ? 1 : null, task.getId());
            expire(task);
            TaskData snapshot = saved(task);
            String before = Json.write(store.runForTask(task.getId()));
            TaskEvent event = type == TaskEvent.Type.DISPATCH_ACK
                    ? TaskEvent.local(type, snapshot, "worker", Instant.ofEpochMilli(1), null)
                    : TaskEvent.report(type, task.getId(), task.getJobId(), task.getExecutionId(), 1, Math.max(1, task.getLastFencingToken()), "worker",
                            Instant.ofEpochMilli(1), null, type == TaskEvent.Type.FAILED ? "failure" : null,
                            null, true, "TIMEOUT");
            assertEquals(TransitionDisposition.REJECTED, apply(store, event).getDisposition(), type.name());
            assertEquals(before, Json.write(store.runForTask(task.getId())));
        }
    }

    @Test
    void resultAndRenewalRacingExpiredRecoveryCannotOverrideLostOrConsumeBudgetTwice() throws Exception {
        TaskData task = running(1);
        expire(task);
        TaskEvent event = store.expiredAttempts(1).get(0).getEvent();
        var pool = Executors.newFixedThreadPool(3);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var recovery = pool.submit(() -> { start.await(); return apply(store, event); });
            var result = pool.submit(() -> { start.await(); return success(task); });
            var renewal = pool.submit(() -> {
                start.await();
                return renew(store, new LeaseRenewal(task.getId(), task.getJobId(), task.getExecutionId(),
                        1, "worker", 1, 1));
            });
            start.countDown();
            assertTrue(recovery.get(5, TimeUnit.SECONDS).isApplied());
            assertEquals(TransitionDisposition.REJECTED, result.get(5, TimeUnit.SECONDS).getDisposition());
            assertEquals(TransitionDisposition.REJECTED, renewal.get(5, TimeUnit.SECONDS).getDisposition());
            assertEquals(AttemptStatus.LOST, current(task).getStatus());
            assertEquals(0, current(task).getLeaseRenewSeq());
            assertEquals(1, saved(task).getRetryCount());
            assertEquals(2, saved(task).getLastFencingToken());
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void lockingPastExpiryRejectsResultAndRecoveryCanThenRevokeUsingCurrentDatabaseTime() throws Exception {
        TaskData task = running(1);
        long expiry = jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class) + 1000;
        jdbc.update("UPDATE ast_task_attempts SET lease_expire_at_ms=? WHERE task_id=?", expiry, task.getId());
        CountDownLatch locking = new CountDownLatch(1);
        source.taskLockReached = locking;
        JdbcTaskStore contender = broker.newTaskStore();
        var pool = Executors.newSingleThreadExecutor();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement("SELECT id FROM ast_tasks WHERE id=? FOR UPDATE")) {
                statement.setString(1, task.getId());
                statement.executeQuery().close();
            }
            var result = pool.submit(() -> apply(contender, TaskEvent.report(TaskEvent.Type.SUCCESS,
                    task.getId(), task.getJobId(), task.getExecutionId(), 1, Math.max(1, task.getLastFencingToken()), "worker", Instant.now(), "{}", null, null, false, null)));
            assertTrue(locking.await(5, TimeUnit.SECONDS));
            assertTrue(jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class) < expiry);
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class) < expiry
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            connection.commit();
            assertEquals(TransitionDisposition.REJECTED, result.get(5, TimeUnit.SECONDS).getDisposition());
            assertTrue(apply(store, store.expiredAttempts(1).get(0).getEvent()).isApplied());
            assertTrue(current(task).getFinishedTime().toEpochMilli() >= expiry);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void recoveryIndexSupportsStatusAndExpiryRange() {
        TaskData task = running(0);
        expire(task);
        List<Object[]> historicalTasks = new java.util.ArrayList<>();
        List<Object[]> historicalAttempts = new java.util.ArrayList<>();
        for (int number = 0; number < 256; number++) {
            String id = UUID.randomUUID().toString();
            historicalTasks.add(new Object[] {id, task.getJobId(), UUID.randomUUID().toString()});
            historicalAttempts.add(new Object[] {UUID.randomUUID().toString(), id});
        }
        jdbc.batchUpdate("INSERT INTO ast_tasks(id,job_id,execution_id,status,current_attempt_no,worker_id,"
                + "created_at_ms,updated_at_ms,finished_at_ms) VALUES(?,?,?,'SUCCESS',1,'worker',1,2,2)", historicalTasks);
        jdbc.batchUpdate("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,"
                + "created_at_ms,updated_at_ms,finished_at_ms) VALUES(?,?,1,'worker','SUCCESS',1,1,2,2)", historicalAttempts);
        jdbc.execute("ANALYZE TABLE ast_task_attempts");
        var plan = jdbc.queryForList("EXPLAIN SELECT task_id FROM ast_task_attempts WHERE status='RUNNING' AND lease_expire_at_ms<=?",
                System.currentTimeMillis());
        assertEquals("idx_attempt_recovery", plan.get(0).get("key"));
        assertTrue(List.of("range", "ref").contains(plan.get(0).get("type")), plan.toString());
    }

    private TaskData running(int retries) {
        Instant now = Instant.now();
        String trigger = store.createTrigger("recovery", now);
        store.saveDraft(trigger, "{\"timeoutMillis\":0,\"retry\":{\"maxRetry\":" + retries
                + ",\"retryIntervalMillis\":0}}", now);
        store.publish(trigger, ignored -> { }, now);
        store.setEnabled(trigger, true, now);
        TaskData task = store.createRun(trigger, now, null).getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", now));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now));
        return saved(task);
    }

    private void expire(TaskData task) {
        jdbc.update("UPDATE ast_task_attempts SET dispatched_at_ms=1,lease_expire_at_ms=2 WHERE task_id=? AND attempt_no=?",
                task.getId(), task.getCurrentAttemptNo());
    }

    private TaskData saved(TaskData task) {
        return TaskEvents.snapshot(store, task.getId());
    }

    private TaskAttempt current(TaskData task) {
        return attempts.find(task.getId(), task.getCurrentAttemptNo()).orElseThrow();
    }

    private TaskTransitionResult success(TaskData task) {
        return apply(store, TaskEvent.report(TaskEvent.Type.SUCCESS, task.getId(), task.getJobId(),
                task.getExecutionId(), task.getCurrentAttemptNo(), Math.max(1, task.getLastFencingToken()), "worker", Instant.now(), "{}", null, null, false, null));
    }

    private void assertRejectedSuccess(TaskData task) {
        assertEquals(TransitionDisposition.REJECTED, success(task).getDisposition());
    }
}
