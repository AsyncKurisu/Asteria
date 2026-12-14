package dev.asteria.storage;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class BrokerScopeIT {
    private JdbcTemplate jdbc;
    private JdbcTemplate admin;
    private String schema;
    private TestBrokerResources local;
    private TestBrokerResources remote;
    private JdbcTaskStore source;
    private JdbcTaskStore other;
    private final Instant now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);

    @BeforeEach
    void setup() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "Dedicated MySQL is required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        schema = "p4scope_" + UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        int query = url.indexOf('?');
        String base = query < 0 ? url : url.substring(0, query);
        String suffix = query < 0 ? "" : url.substring(query);
        var dataSource = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + schema + suffix, user, password);
        Flyway.configure().dataSource(dataSource).load().migrate();
        jdbc = new JdbcTemplate(dataSource);
        local = new TestBrokerResources(dataSource, "test-broker", List.of("test-broker"));
        remote = new TestBrokerResources(dataSource, "other-broker", List.of("test-broker"));
        source = local.newTaskStore();
        other = remote.newTaskStore();
    }

    @AfterEach
    void cleanup() {
        if (remote != null) {
            remote.close();
        }
        if (local != null) {
            local.close();
        }
        if (admin != null && schema != null) {
            admin.execute("DROP DATABASE " + schema);
        }
    }

    @Test
    void foreignBrokerCannotCreateMaintainOrCompleteAnOwnedRun() {
        String trigger = trigger("{}");
        assertThrows(BucketOwnershipException.class, () -> other.createRun(trigger, now));
        RunData run = source.createRun(trigger, now);
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        assertEquals("test-broker", run.getBrokerId());
        assertFalse(TaskEvents.assign(other, task.getId(), "worker", now));
        assertTrue(TaskEvents.assign(source, task.getId(), "worker", now));
        assertTrue(other.activeTasks().stream().noneMatch(value -> value.getId().equals(task.getId())));
        assertFalse(TaskEvents.started(other, task.getId(), task.getJobId(), "worker", now));
        assertTrue(TaskEvents.started(source, task.getId(), task.getJobId(), "worker", now));
        assertFalse(TaskEvents.finish(other, task.getId(), task.getJobId(), "worker", true, "{}", null, null, now));
        assertTrue(TaskEvents.finish(source, task.getId(), task.getJobId(), "worker", true, "{}", null, null, now));
    }

    @Test
    void missingTriggerIsNotReportedAsAnOwnerRedirect() {
        assertThrows(java.util.NoSuchElementException.class,
                () -> other.createRun(UUID.randomUUID().toString(), now));
    }

    @Test
    void drainingRejectsRootsButPermitsExistingRetryToFinish() {
        String trigger = trigger("{\"retry\":{\"maxRetry\":1,\"retryIntervalMillis\":0}}");
        RunData run = source.createRun(trigger, now);
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        try {
            jdbc.update("UPDATE ast_buckets SET state='DRAINING' WHERE id=?", run.getBucketId());
            assertThrows(BucketOwnershipException.class, () -> source.createRun(trigger, now));
            assertTrue(TaskEvents.assign(source, task.getId(), "worker", now));
            assertTrue(TaskEvents.started(source, task.getId(), task.getJobId(), "worker", now));
            assertTrue(TaskEvents.finish(source, task.getId(), task.getJobId(), "worker", false, null, "failed", null, now));
            assertTrue(TaskEvents.dueRetryRuns(other, now.plusMillis(1), 100).isEmpty());
            assertTrue(TaskEvents.dueRetryRuns(source, now.plusMillis(1), 100).stream()
                    .anyMatch(value -> value.getId().equals(run.getId())));
            assertTrue(TaskEvents.assign(source, task.getId(), "worker", now.plusMillis(1)));
            assertTrue(TaskEvents.started(source, task.getId(), task.getJobId(), "worker", now.plusMillis(1)));
            assertTrue(TaskEvents.finish(source, task.getId(), task.getJobId(), "worker", true, "{}", null, null, now.plusMillis(1)));
        } finally {
            jdbc.update("UPDATE ast_buckets SET state='ACTIVE' WHERE id=?", run.getBucketId());
        }
    }

    @Test
    void retirementRejectsNewRunsAndOccurrenceClaimsWhileExistingWorkFinishes() {
        String ordinary = trigger("{}");
        RunData run = source.createRun(ordinary, now);
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        String scheduled = source.createTrigger("retiring-occurrence", now);
        source.saveDraft(scheduled, "{}", now);
        source.publishScheduled(scheduled, ignored -> new ScheduleDefinition("FIXED_RATE", null, "UTC",
                1000L, 0L, now), now);
        source.setEnabled(scheduled, true, now);
        String schedule = jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=?", String.class, scheduled);
        int bucket = jdbc.queryForObject("SELECT bucket_id FROM ast_schedules WHERE id=?", Integer.class, schedule);
        BucketWriteScope scope = local.getAuthorization().currentScope(bucket).orElseThrow();
        assertTrue(source.saveOccurrenceWindow(schedule, now, List.of(now), now.plusSeconds(1), now, scope));
        String occurrence = jdbc.queryForObject("SELECT id FROM ast_occurrences WHERE schedule_id=?", String.class, schedule);
        new JdbcRebalanceStore(jdbc.getDataSource()).requestDrain(local.getSession());
        assertThrows(BrokerRetiringException.class, () -> source.createRun(ordinary, now));
        assertThrows(BrokerRetiringException.class, () -> source.claimOccurrence(occurrence, now, null, scope));
        assertEquals("WAITING", jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
        assertTrue(TaskEvents.assign(source, task.getId(), "worker", now));
        assertTrue(TaskEvents.started(source, task.getId(), task.getJobId(), "worker", now));
        assertTrue(TaskEvents.finish(source, task.getId(), task.getJobId(), "worker", true, "{}", null, null, now));
    }

    @Test
    void retirementRejectsManualRetryWithoutChangingDeadTask() {
        RunData run = source.createRun(trigger("{}"), now);
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(source, task.getId(), "worker", now));
        assertTrue(TaskEvents.started(source, task.getId(), task.getJobId(), "worker", now));
        assertTrue(TaskEvents.finish(source, task.getId(), task.getJobId(), "worker", false, null, "failed", null, now));
        TaskData dead = source.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
        assertEquals("DEAD", dead.getStatus());
        new JdbcRebalanceStore(jdbc.getDataSource()).requestDrain(local.getSession());
        var event = TaskEvent.manualRetry(dead, dead.getVersion(), now.plusMillis(1), "repair", null)
                .withScope(local.getAuthorization().currentScope(run.getBucketId()).orElseThrow());
        assertThrows(BrokerRetiringException.class, () -> source.applyTaskEvent(event));
        assertEquals("DEAD", source.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getStatus());
    }

    @Test
    void retirementWaitsForAnAdmittedRootTransactionBeforeBlockingLaterRoots() throws Exception {
        String trigger = trigger("{}");
        var guard = new BucketWriteGuard(jdbc.getDataSource(), local.getSession(), local.getAuthorization());
        var held = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var drainStarted = new java.util.concurrent.CountDownLatch(1);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var admitted = executor.submit(() -> {
                var tx = new org.springframework.transaction.support.TransactionTemplate(
                        new org.springframework.jdbc.datasource.DataSourceTransactionManager(jdbc.getDataSource()));
                tx.executeWithoutResult(status -> {
                    guard.requireRootAdmission();
                    held.countDown();
                    try {
                        assertTrue(release.await(10, java.util.concurrent.TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(failure);
                    }
                });
            });
            assertTrue(held.await(10, java.util.concurrent.TimeUnit.SECONDS));
            var retirement = executor.submit(() -> {
                drainStarted.countDown();
                new JdbcRebalanceStore(jdbc.getDataSource()).requestDrain(local.getSession());
            });
            assertTrue(drainStarted.await(10, java.util.concurrent.TimeUnit.SECONDS));
            assertThrows(java.util.concurrent.TimeoutException.class,
                    () -> retirement.get(300, java.util.concurrent.TimeUnit.MILLISECONDS));
            release.countDown();
            admitted.get(10, java.util.concurrent.TimeUnit.SECONDS);
            retirement.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertThrows(BrokerRetiringException.class, () -> source.createRun(trigger, now));
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void loadedOccurrenceIsRecheckedAfterTransferAndClaimedExactlyOnce() throws Exception {
        String trigger = source.createTrigger("occurrence-transfer", now);
        source.saveDraft(trigger, "{}", now);
        source.publishScheduled(trigger, ignored -> new ScheduleDefinition("FIXED_RATE", null, "UTC",
                1000L, 0L, now), now);
        source.setEnabled(trigger, true, now);
        String schedule = jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=?", String.class, trigger);
        int scheduleBucket = jdbc.queryForObject("SELECT bucket_id FROM ast_schedules WHERE id=?", Integer.class, schedule);
        BucketWriteScope scheduleScope = local.getAuthorization().currentScope(scheduleBucket).orElseThrow();
        assertTrue(source.saveOccurrenceWindow(schedule, now, List.of(now), now.plusSeconds(1), now, scheduleScope));
        String occurrence = jdbc.queryForObject("SELECT id FROM ast_occurrences WHERE schedule_id=?", String.class, schedule);
        int bucket = jdbc.queryForObject("SELECT bucket_id FROM ast_occurrences WHERE id=?", Integer.class, occurrence);
        BucketWriteScope oldScope = local.getAuthorization().currentScope(bucket).orElseThrow();
        JdbcBucketStore buckets = new JdbcBucketStore(jdbc.getDataSource());
        buckets.requestTransfer(bucket, "other-broker", now, oldScope, local.getSession(), local.getAuthorization());
        buckets.advanceTransfers(local.getSession(), now, ignored -> true, local.getAuthorization());
        BucketWriteScope newScope = remote.adoptTransferred(bucket);
        assertThrows(BrokerFencedException.class, () -> source.claimOccurrence(occurrence, now, null, oldScope));
        assertEquals("WAITING", jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
        try (var pool = new ClosingPool()) {
            var first = pool.executor.submit(() -> other.claimOccurrence(occurrence, now, null, newScope));
            var second = pool.executor.submit(() -> other.claimOccurrence(occurrence, now, null, newScope));
            int created = (first.get(10, java.util.concurrent.TimeUnit.SECONDS) == null ? 0 : 1)
                    + (second.get(10, java.util.concurrent.TimeUnit.SECONDS) == null ? 0 : 1);
            assertEquals(1, created);
        }
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=?", Integer.class, occurrence));
        assertEquals("other-broker", jdbc.queryForObject("SELECT broker_id FROM ast_runs WHERE occurrence_id=?", String.class, occurrence));
    }

    @Test
    void restartMarksPossiblyDeliveredWorkUnknownButRetainsSafeReadyWork() {
        RunData active = source.createRun(trigger("{}"), now);
        RunData ready = source.createRun(trigger("{}"), now);
        TaskData task = active.getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(source, task.getId(), "worker", now));
        TaskEvents.recoverUnconfirmedTasks(source, now);
        assertEquals("UNKNOWN", source.getRun(active.getId()).getStatus());
        assertEquals("READY", source.getRun(ready.getId()).getStatus());
        assertTrue(source.readyRuns(1000).stream().anyMatch(run -> run.getId().equals(ready.getId())));
        assertTrue(other.readyRuns(1000).isEmpty());
    }

    @Test
    void dispatchPagesContinuePastUnchangedCandidatesWithoutCrossingOwnerOrRetryDueTime() {
        String trigger = trigger("{\"retry\":{\"maxRetry\":1,\"retryIntervalMillis\":1000}}");
        var tasks = java.util.stream.IntStream.range(0, 3).mapToObj(ignored -> source.createRun(trigger, now))
                .map(run -> run.getJobs().get(0).getTasks().get(0)).toList();
        var ready = tasks.stream().map(TaskData::getId).sorted().toList();
        var readyPage = source.readyTaskCandidates(now, null, 2);
        assertEquals(ready.subList(0, 2), taskIds(readyPage));
        assertEquals(ready.subList(2, 3), taskIds(source.readyTaskCandidates(now, ready.get(1), 2)));
        assertEquals(readyPage.get(0).getScope().getEpoch(), readyPage.get(1).getScope().getEpoch());
        assertTrue(other.readyTaskCandidates(now, null, 2).isEmpty());

        for (TaskData task : tasks) {
            String id = task.getId();
            assertTrue(TaskEvents.assign(source, id, "worker", now));
            assertTrue(TaskEvents.started(source, id, task.getJobId(), "worker", now));
            assertTrue(TaskEvents.finish(source, id, task.getJobId(), "worker", false, null, "failed", null, now));
        }
        Instant due = now.plusSeconds(1);
        assertTrue(source.dueRetryTaskCandidates(due.minusMillis(1), due.minusMillis(1), null, null, 2).isEmpty());
        var retryPage = source.dueRetryTaskCandidates(due, due, null, null, 2);
        assertEquals(ready.subList(0, 2), taskIds(retryPage));

        Instant later = now.plusMillis(100);
        TaskData laterTask = source.createRun(trigger, later).getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(source, laterTask.getId(), "worker", later));
        assertTrue(TaskEvents.started(source, laterTask.getId(), laterTask.getJobId(), "worker", later));
        assertTrue(TaskEvents.finish(source, laterTask.getId(), laterTask.getJobId(), "worker", false,
                null, "failed", null, later));
        Instant laterDue = later.plusSeconds(1);
        assertEquals(ready.subList(2, 3), taskIds(source.dueRetryTaskCandidates(laterDue, due, due, ready.get(1), 2)));
        assertEquals(List.of(laterTask.getId()),
                taskIds(source.dueRetryTaskCandidates(laterDue, laterDue, due, ready.get(2), 2)));
        assertTrue(other.dueRetryTaskCandidates(due, due, null, null, 2).isEmpty());
        assertEquals("RETRY_WAIT", jdbc.queryForObject("SELECT status FROM ast_tasks WHERE id=?",
                String.class, ready.get(0)));
    }

    private static List<String> taskIds(List<ScopedTaskCandidate> candidates) {
        return candidates.stream().map(candidate -> candidate.getTask().getId()).toList();
    }

    @Test
    void foreignTimeoutCancellationAndDisconnectMaintenanceCannotChangeSourceTask() {
        RunData run = source.createRun(trigger("{\"timeoutMillis\":100}"), now);
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        TaskEvents.assign(source, task.getId(), "worker", now);
        TaskEvents.started(source, task.getId(), task.getJobId(), "worker", now);
        Instant expired = now.plusSeconds(1);
        assertTrue(source.expiredTasks(expired, 1000).stream().anyMatch(value -> value.getId().equals(task.getId())));
        assertTrue(other.expiredTasks(expired, 1000).isEmpty());
        assertNull(TaskEvents.requestCancellation(other, task.getId(), expired));
        TaskEvents.disconnected(other, task.getId(), "wrong Broker", expired);
        assertEquals("RUNNING", source.getRun(run.getId()).getStatus());
        assertNotNull(TaskEvents.requestCancellation(source, task.getId(), expired));
        assertTrue(other.expiredCancellations(expired.plusSeconds(10), 1000, 100).isEmpty());
        TaskEvents.markCancellationUnknown(other, task.getId(), "wrong Broker", expired.plusSeconds(10));
        assertEquals("CANCEL_REQUESTED", source.getRun(run.getId()).getStatus());
        assertTrue(TaskEvents.stopped(source, task.getId(), task.getJobId(), "worker", expired.plusSeconds(1)));
    }

    private static final class ClosingPool implements AutoCloseable {
        private final java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newFixedThreadPool(2);

        @Override
        public void close() {
            executor.shutdownNow();
        }
    }

    private String trigger(String configuration) {
        String id = source.createTrigger("scope-" + UUID.randomUUID(), now);
        source.saveDraft(id, configuration, now);
        source.publish(id, ignored -> {}, now);
        source.setEnabled(id, true, now);
        return id;
    }
}
