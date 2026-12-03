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

class LeaseRenewalStoreIT {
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
        assertNotNull(url, "Real MySQL URL is required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        schema = "p3m2_renew_" + UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema);
        int query = url.indexOf('?');
        String base = query < 0 ? url : url.substring(0, query);
        String suffix = query < 0 ? "" : url.substring(query);
        source = new ObservingDataSource(base.substring(0, base.lastIndexOf('/') + 1)
                + schema + suffix, user, password);
        jdbc = new JdbcTemplate(source);
        Flyway.configure().dataSource(source).load().migrate();
        broker = new TestBrokerResources(source, "broker", List.of("broker"));
        store = broker.newTaskStore(Duration.ofSeconds(5));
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
    void extendsOnceAndDuplicateDoesNotWriteOrAggregate() {
        TaskData task = running();
        TaskAttempt first = current(task);
        LeaseRenewalResult accepted = renew(store, renewal(task, 1));
        assertEquals(TransitionDisposition.APPLIED, accepted.getDisposition());
        TaskAttempt renewed = current(task);
        assertEquals(1, renewed.getLeaseRenewSeq());
        assertTrue(renewed.getLeaseExpireAt().compareTo(first.getLeaseExpireAt()) >= 0);
        assertTrue(accepted.getRemainingLeaseMillis() > 0);
        assertEquals(task.getVersion() + 1, saved(task).getVersion());
        assertEquals(task.getLastFencingToken(), saved(task).getLastFencingToken());
        assertEquals(task.getTimeoutAt(), saved(task).getTimeoutAt());
        assertEquals(task.getRetryCount(), saved(task).getRetryCount());
        String before = Json.write(store.runForTask(task.getId()));
        assertEquals(TransitionDisposition.DUPLICATE, renew(store, renewal(task, 1)).getDisposition());
        assertEquals(before, Json.write(store.runForTask(task.getId())));
        assertEquals(Json.write(renewed), Json.write(current(task)));
        assertEquals("RUNNING", store.runForTask(task.getId()).getStatus());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences", Integer.class));
        assertEquals(TransitionDisposition.REJECTED, renew(store, renewal(task, 3)).getDisposition());
    }

    @Test
    void rejectsWrongTokenIdentityAndExpiredRenewalWithoutRevivingAttempt() {
        TaskData task = running();
        String before = Json.write(store.runForTask(task.getId()));
        assertRejected(renew(store, new LeaseRenewal(task.getId(), task.getJobId(),
                task.getExecutionId(), 1, "worker", 99, 1)));
        assertRejected(renew(store, new LeaseRenewal(task.getId(), task.getJobId(),
                UUID.randomUUID().toString(), 1, "worker", 1, 1)));
        assertRejected(renew(store, new LeaseRenewal(task.getId(), task.getJobId(),
                task.getExecutionId(), 2, "worker", 1, 1)));
        assertRejected(renew(store, new LeaseRenewal(task.getId(), task.getJobId(),
                task.getExecutionId(), 1, "other-worker", 1, 1)));
        assertEquals(before, Json.write(store.runForTask(task.getId())));
        jdbc.update("UPDATE ast_task_attempts SET dispatched_at_ms=1,lease_expire_at_ms=2 WHERE task_id=?", task.getId());
        String expired = Json.write(current(task));
        assertRejected(renew(store, renewal(task, 1)));
        assertEquals(expired, Json.write(current(task)));
        assertEquals("RUNNING", saved(task).getStatus(), "Renewal rejection is not recovery or cancellation");
    }

    @Test
    void concurrentRequestsApplyOnceAndRollbackBothRowsOnPersistenceFailure() throws Exception {
        TaskData task = running();
        var executor = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var left = executor.submit(() -> {
                start.await();
                return renew(store, renewal(task, 1));
            });
            var right = executor.submit(() -> {
                start.await();
                return renew(store, renewal(task, 1));
            });
            start.countDown();
            List<TransitionDisposition> results = List.of(left.get(10, TimeUnit.SECONDS).getDisposition(),
                    right.get(10, TimeUnit.SECONDS).getDisposition());
            assertEquals(1, results.stream().filter(TransitionDisposition.APPLIED::equals).count());
            assertEquals(1, results.stream().filter(TransitionDisposition.DUPLICATE::equals).count());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
        TaskData before = saved(task);
        String history = Json.write(current(task));
        jdbc.execute("ALTER TABLE ast_tasks ADD CONSTRAINT reject_renew_version CHECK (version<>"
                + (before.getVersion() + 1) + ")");
        try {
            assertThrows(RuntimeException.class, () -> renew(store, renewal(task, 2)));
            assertEquals(history, Json.write(current(task)));
            assertEquals(before.getVersion(), saved(task).getVersion());
        } finally {
            jdbc.execute("ALTER TABLE ast_tasks DROP CHECK reject_renew_version");
        }
    }

    @Test
    void terminalCancelUnknownAndNonOwnerCannotRenewButDrainingCan() {
        TaskData task = running();
        jdbc.update("UPDATE ast_buckets SET state='DRAINING'");
        assertEquals(TransitionDisposition.APPLIED, renew(store, renewal(task, 1)).getDisposition());
        assertRejected(new JdbcTaskStore(jdbc.getDataSource(), "other").renewLease(renewal(task, 2)));
        TaskData snapshot = saved(task);
        assertTrue(apply(store, TaskEvent.local(TaskEvent.Type.CONNECTION_UNKNOWN,
                snapshot, "worker", Instant.now(), "connection lost")).isApplied());
        assertRejected(renew(store, renewal(task, 2)));
        assertEquals(1, current(task).getLeaseRenewSeq());
        assertTrue(apply(store, TaskEvent.report(TaskEvent.Type.SUCCESS, task.getId(), task.getJobId(),
                task.getExecutionId(), 1, Math.max(1, task.getLastFencingToken()), "worker", Instant.now(), "{}", null, null, true, null)).isApplied());
        assertRejected(renew(store, renewal(task, 2)));
        assertEquals(1, current(task).getLeaseRenewSeq());
        assertEquals("SUCCESS", saved(task).getStatus());
    }

    @Test
    void waitsForTaskLockBeforeReadingAuthoritativeTime() throws Exception {
        TaskData task = running();
        var executor = Executors.newSingleThreadExecutor();
        CountDownLatch locking = new CountDownLatch(1);
        long expiry = databaseMillis() + 2000;
        jdbc.update("UPDATE ast_task_attempts SET lease_expire_at_ms=? WHERE task_id=?", expiry, task.getId());
        source.taskLockReached = locking;
        JdbcTaskStore contender = broker.newTaskStore(Duration.ofSeconds(5));
        try (var connection = jdbc.getDataSource().getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement("SELECT id FROM ast_tasks WHERE id=? FOR UPDATE")) {
                statement.setString(1, task.getId());
                statement.executeQuery().close();
            }
            var pending = executor.submit(() -> renew(contender, renewal(task, 1)));
            assertTrue(locking.await(5, TimeUnit.SECONDS));
            assertTrue(databaseMillis() < expiry, "Contender must reach the held lock before lease expiry");
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (databaseMillis() < expiry && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(databaseMillis() >= expiry);
            connection.commit();
            assertRejected(pending.get(10, TimeUnit.SECONDS));
            assertEquals(0, current(task).getLeaseRenewSeq());
            assertEquals(expiry, current(task).getLeaseExpireAt().toEpochMilli());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void renewalRacesWithSuccessFailureAndCancellationWithoutOverwritingTheirFacts() throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            for (TaskEvent.Type type : List.of(TaskEvent.Type.SUCCESS, TaskEvent.Type.FAILED,
                    TaskEvent.Type.REQUEST_TIMEOUT)) {
                TaskData initial = running();
                if (type == TaskEvent.Type.REQUEST_TIMEOUT) {
                    jdbc.update("UPDATE ast_tasks SET timeout_at_ms=1 WHERE id=?", initial.getId());
                }
                TaskData task = saved(initial);
                TaskEvent event = type == TaskEvent.Type.REQUEST_TIMEOUT
                        ? TaskEvent.local(type, task, "worker", Instant.now(), null)
                        : TaskEvent.report(type, task.getId(), task.getJobId(), task.getExecutionId(),
                        task.getCurrentAttemptNo(), Math.max(1, task.getLastFencingToken()), "worker", Instant.now(),
                        type == TaskEvent.Type.SUCCESS ? "{}" : null,
                        type == TaskEvent.Type.FAILED ? "expected failure" : null, null, true, null);
                CountDownLatch start = new CountDownLatch(1);
                var renewal = executor.submit(() -> {
                    start.await();
                    return renew(store, renewal(task, 1));
                });
                var completion = executor.submit(() -> {
                    start.await();
                    return apply(store, event);
                });
                start.countDown();
                LeaseRenewalResult result = renewal.get(10, TimeUnit.SECONDS);
                TaskTransitionResult completed = completion.get(10, TimeUnit.SECONDS);
                if (!completed.isApplied()) {
                    assertEquals(TaskEvent.Type.REQUEST_TIMEOUT, type);
                    assertTrue(apply(store, TaskEvent.local(type, saved(task), "worker",
                            Instant.now(), null)).isApplied(), "Scanner may retry its stale version");
                }
                String expected = type == TaskEvent.Type.SUCCESS ? "SUCCESS"
                        : type == TaskEvent.Type.FAILED ? "DEAD" : "CANCEL_REQUESTED";
                assertEquals(expected, saved(task).getStatus());
                long renewed = result.getDisposition() == TransitionDisposition.APPLIED ? 1 : 0;
                assertEquals(renewed, current(task).getLeaseRenewSeq());
                assertEquals(task.getVersion() + 1 + renewed, saved(task).getVersion());
                String history = Json.write(current(task));
                assertRejected(renew(store, renewal(task, renewed + 1)));
                assertEquals(history, Json.write(current(task)));
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void oldTokenAndAttemptCannotRenewAfterRetryAndOldHistoryStaysFrozen() {
        TaskData first = running(1);
        assertEquals(TransitionDisposition.APPLIED, renew(store, renewal(first, 1)).getDisposition());
        assertTrue(TaskEvents.finish(store, first.getId(), first.getJobId(), "worker", false,
                null, "retry", null, Instant.now()));
        String history = Json.write(attempts.find(first.getId(), 1).orElseThrow());
        assertTrue(TaskEvents.assign(store, first.getId(), "worker", Instant.now()));
        assertTrue(TaskEvents.started(store, first.getId(), first.getJobId(), "worker", Instant.now()));
        TaskData second = saved(first);
        assertEquals(2, second.getCurrentAttemptNo());
        assertRejected(renew(store, renewal(first, 2)));
        assertRejected(renew(store, new LeaseRenewal(second.getId(), second.getJobId(), second.getExecutionId(),
                2, "worker", first.getLastFencingToken(), 1)));
        assertEquals(TransitionDisposition.APPLIED, renew(store, renewal(second, 1)).getDisposition());
        assertEquals(first.getExecutionId(), second.getExecutionId());
        assertEquals(history, Json.write(attempts.find(first.getId(), 1).orElseThrow()));
    }

    private long databaseMillis() {
        return jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
    }

    private TaskData running() {
        return running(0);
    }

    private TaskData running(int maxRetry) {
        Instant now = Instant.now();
        String trigger = store.createTrigger("renew", now);
        store.saveDraft(trigger, "{\"timeoutMillis\":0,\"retry\":{\"maxRetry\":" + maxRetry
                + ",\"retryIntervalMillis\":0}}", now);
        store.publish(trigger, ignored -> { }, now);
        store.setEnabled(trigger, true, now);
        TaskData task = store.createRun(trigger, now, null).getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", now));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now));
        return saved(task);
    }

    private TaskData saved(TaskData task) {
        return store.runForTask(task.getId()).getJobs().get(0).getTasks().get(0);
    }

    private TaskAttempt current(TaskData task) {
        return attempts.find(task.getId(), task.getCurrentAttemptNo()).orElseThrow();
    }

    private LeaseRenewal renewal(TaskData task, long seq) {
        return new LeaseRenewal(task.getId(), task.getJobId(), task.getExecutionId(),
                task.getCurrentAttemptNo(), task.getWorkerId(), task.getLastFencingToken(), seq);
    }

    private void assertRejected(LeaseRenewalResult result) {
        assertEquals(TransitionDisposition.REJECTED, result.getDisposition());
        assertNull(result.getLeaseExpireAt());
        assertNull(result.getRemainingLeaseMillis());
    }
}
