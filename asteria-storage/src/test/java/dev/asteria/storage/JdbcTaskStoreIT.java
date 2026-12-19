package dev.asteria.storage;

import org.flywaydb.core.Flyway;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class JdbcTaskStoreIT {
    private JdbcTaskStore store;
    private JdbcTemplate schemaAdmin;
    private String schemaName;
    private TestBrokerResources broker;
    private JdbcTemplate jdbc;
    private final List<String> scheduledTriggerIds = new ArrayList<>();
    private final List<String> workflowIds = new ArrayList<>();
    private final Instant now = Instant.parse("2026-10-09T00:00:00Z");

    @BeforeEach
    void database() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "integration requires a dedicated ASTERIA_TEST_MYSQL_URL");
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
    }

    @AfterEach
    void cleanScheduledRowsCreatedByThisTest() {
        if (broker != null) {
            broker.close();
        }
        for (String triggerId : scheduledTriggerIds) {
            jdbc.update("DELETE m FROM ast_task_manual_retries m JOIN ast_tasks t ON t.id=m.task_id "
                    + "JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", triggerId);
            jdbc.update("DELETE a FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id "
                    + "JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", triggerId);
            jdbc.update("DELETE t FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                    + "JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", triggerId);
            jdbc.update("DELETE j FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id WHERE r.trigger_id=?", triggerId);
            jdbc.update("DELETE FROM ast_runs WHERE trigger_id=?", triggerId);
            jdbc.update("DELETE o FROM ast_occurrences o JOIN ast_schedules s ON s.id=o.schedule_id "
                    + "WHERE s.trigger_id=?", triggerId);
            jdbc.update("DELETE FROM ast_schedules WHERE trigger_id=?", triggerId);
            jdbc.update("DELETE FROM ast_trigger_revisions WHERE trigger_id=?", triggerId);
            jdbc.update("DELETE FROM ast_triggers WHERE id=?", triggerId);
        }
        for (String workflowId : workflowIds) {
            jdbc.update("DELETE FROM ast_workflow_revisions WHERE workflow_id=?", workflowId);
            jdbc.update("DELETE FROM ast_workflows WHERE id=?", workflowId);
        }
        if (schemaAdmin != null && schemaName != null) {
            schemaAdmin.execute("DROP DATABASE " + schemaName);
        }
    }

    private BucketWriteScope scheduleScope(String scheduleId) {
        Integer bucket = jdbc.queryForObject("SELECT bucket_id FROM ast_schedules WHERE id=?", Integer.class, scheduleId);
        return broker.getAuthorization().currentScope(bucket).orElseThrow();
    }

    @Test
    void dispatchStatesAreVisibleAcrossTheHierarchy() {
        RunData run = ready();
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", now));
        assertHierarchyStatus(run.getId(), "DISPATCHING");
        TaskEvents.acknowledge(store, task.getId(), now);
        assertHierarchyStatus(run.getId(), "DISPATCHED");
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now));
        assertHierarchyStatus(run.getId(), "RUNNING");
        TaskEvents.acknowledge(store, task.getId(), now.plusSeconds(1));
        assertHierarchyStatus(run.getId(), "RUNNING");
    }

    @Test
    void lateDispatchTimeoutCannotOverrideConfirmedStart() {
        RunData run = ready();
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        TaskEvents.assign(store, task.getId(), "worker", now);
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now));
        TaskEvents.uncertain(store, task.getId(), "Dispatch ACK timed out", now.plusSeconds(1));
        assertHierarchyStatus(run.getId(), "RUNNING");
        assertNull(store.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getErrorMessage());
    }

    private void assertHierarchyStatus(String runId, String expected) {
        RunData saved = store.getRun(runId);
        assertEquals(expected, saved.getStatus());
        assertEquals(expected, saved.getJobs().get(0).getStatus());
        assertEquals("FAILED".equals(expected) ? "DEAD" : expected, saved.getJobs().get(0).getTasks().get(0).getStatus());
    }

    @Test
    void publishedRevisionIsFrozenAndRunKeepsItsHierarchy() {
        String trigger = store.createTrigger("ordinary", now);
        assertThrows(IllegalStateException.class, () -> store.createRun(trigger, now));
        store.saveDraft(trigger, "{\"executorName\":\"first\"}", now);
        assertEquals(1, store.publish(trigger, draft -> {}, now));
        store.setEnabled(trigger, true, now);
        RunData run = store.createRun(trigger, now);
        assertNull(run.getOccurrenceId(), "manual Run must not reference a synthetic Occurrence");
        store.saveDraft(trigger, "{\"executorName\":\"second\"}", now);
        assertEquals(2, store.publish(trigger, draft -> {}, now));
        RunData saved = store.getRun(run.getId());
        assertEquals(1, saved.getRevision());
        assertTrue(saved.getConfiguration().contains("first"));
        assertEquals(1, saved.getJobs().size());
        assertEquals(1, saved.getJobs().get(0).getTasks().size());
        assertEquals(saved.getId(), saved.getJobs().get(0).getRunId());
        assertEquals(saved.getJobs().get(0).getId(), saved.getJobs().get(0).getTasks().get(0).getJobId());
    }

    @Test
    void startedBeforeAckAndDuplicateSuccessDoNotRegressOrOverwrite() {
        RunData run = ready();
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", now));
        assertFalse(TaskEvents.started(store, task.getId(), task.getJobId(), "impostor", now));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now));
        TaskEvents.acknowledge(store, task.getId(), now.plusSeconds(1));
        assertEquals("RUNNING", store.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getStatus());
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker", true, "{\"value\":1}", null, null, now.plusSeconds(2)));
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker", true, "{\"value\":1}", null, null, now.plusSeconds(3)));
        assertFalse(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker", false, null, "late", null, now.plusSeconds(4)));
        RunData saved = store.getRun(run.getId());
        assertEquals("SUCCESS", saved.getStatus());
        assertEquals("SUCCESS", saved.getJobs().get(0).getStatus());
        TaskData completed = saved.getJobs().get(0).getTasks().get(0);
        assertTrue(completed.getResult().contains("1"));
        assertEquals(now.plusSeconds(2), completed.getFinishedTime());
    }

    @Test
    void confirmedFailureRetriesSameTaskAfterFixedIntervalAndStopsAtMaxRetry() {
        RunData run = readyWithRetry(1, 1000, 5000);
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        assertEquals(now.plusMillis(5000).toEpochMilli(), jdbc.queryForObject(
                "SELECT timeout_at_ms FROM ast_tasks WHERE id=?", Long.class, task.getId()));
        assertTrue(TaskEvents.assign(store, task.getId(), "worker-one", now));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker-one", now));

        Instant failedAt = now.plusSeconds(1);
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker-one", false,
                null, "known failure", null, failedAt));
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker-one", false,
                null, "known failure", null, failedAt.plusMillis(1)));
        RunData retryWait = store.getRun(run.getId());
        assertHierarchyStatus(run.getId(), "RETRY_WAIT");
        assertEquals(1, jdbc.queryForObject("SELECT retry_count FROM ast_tasks WHERE id=?", Integer.class, task.getId()));
        assertEquals("known failure", retryWait.getJobs().get(0).getTasks().get(0).getErrorMessage());
        assertEquals(failedAt.plusMillis(1000).toEpochMilli(), jdbc.queryForObject(
                "SELECT next_retry_at_ms FROM ast_tasks WHERE id=?", Long.class, task.getId()));
        assertTrue(TaskEvents.dueRetryRuns(store, failedAt.plusMillis(999), 10).isEmpty());
        List<RunData> readyRuns = TaskEvents.dueRetryRuns(store, failedAt.plusMillis(1000), 10);
        assertEquals(1, readyRuns.size());
        assertEquals(run.getId(), readyRuns.get(0).getId());
        assertEquals(task.getId(), readyRuns.get(0).getJobs().get(0).getTasks().get(0).getId());
        assertHierarchyStatus(run.getId(), "RETRY_WAIT");

        assertTrue(TaskEvents.assign(store, task.getId(), "worker-two", failedAt.plusSeconds(2)));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker-two", failedAt.plusSeconds(2)));
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker-two", false,
                null, "second known failure", null, failedAt.plusSeconds(3)));
        assertHierarchyStatus(run.getId(), "FAILED");
        assertEquals(1, jdbc.queryForObject("SELECT retry_count FROM ast_tasks WHERE id=?", Integer.class, task.getId()));
    }

    @Test
    void brokerLocalPreExecutionFailureCanEnterRetryWait() {
        RunData run = readyWithRetry(2, 0, 0);
        TaskData task = run.getJobs().get(0).getTasks().get(0);

        TaskEvents.reject(store, task.getId(), "No eligible Worker", now);

        assertHierarchyStatus(run.getId(), "RETRY_WAIT");
        assertEquals(1, jdbc.queryForObject("SELECT retry_count FROM ast_tasks WHERE id=?", Integer.class, task.getId()));
        assertNotNull(store.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getErrorMessage());
    }

    @Test
    void failedPublicationRollsBackAndUnknownDoesNotBecomeReady() {
        RunData run = ready();
        store.saveDraft(run.getTriggerId(), "{}", now);
        assertThrows(IllegalArgumentException.class, () -> store.publish(run.getTriggerId(), draft -> {
            throw new IllegalArgumentException("invalid draft");
        }, now));
        assertEquals(1, store.getTrigger(run.getTriggerId()).getPublishedRevision());
        TaskData task = run.getJobs().get(0).getTasks().get(0);
        TaskEvents.assign(store, task.getId(), "worker", now);
        TaskEvents.uncertain(store, task.getId(), "connection lost", now);
        assertEquals("UNKNOWN", store.getRun(run.getId()).getStatus());
        assertFalse(TaskEvents.assign(store, task.getId(), "another", now));
        assertFalse(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker", false, null, "late failure", null, now));
        assertEquals("UNKNOWN", store.getRun(run.getId()).getStatus());
    }

    @Test
    void lookAheadDoesNotClaimEarlyAndConcurrentOffersObserveCommittedRoots() {
        Instant first = now.plusSeconds(1);
        Instant second = first.plusSeconds(1);
        String id = scheduled("FIXED_RATE", null, 1000L, first);
        assertTrue(store.saveOccurrenceWindow(id, first, List.of(first, second), second.plusSeconds(1),
                now, scheduleScope(id)));
        var hint = new java.util.concurrent.atomic.AtomicReference<Instant>();
        assertTrue(store.claimWindow(now, first, 10, null, run -> fail("early dispatch"),
                hint::set, Runnable::run).isEmpty());
        assertEquals(first, hint.get());
        assertFalse(store.hasMaintenanceWork());
        var offered = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var runs = store.claimWindow(second, second, 10, null, run -> {
                assertFalse(org.springframework.transaction.support.TransactionSynchronizationManager
                        .isActualTransactionActive());
                assertTrue(offered.add(run.getId()));
                var route = store.routeForTask(run.getJobs().get(0).getTasks().get(0).getId());
                assertEquals(run.getId(), route.getId());
                assertTrue(run.getScope().sameGrant(route.getScope()));
                assertFalse(route.isMultiTask());
                assertEquals(Boolean.TRUE, jdbc.queryForObject(
                        "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run.getId()));
            }, wake -> fail("nothing pending"), executor);
            assertEquals(2, runs.size());
            assertEquals(2, offered.size());
            assertTrue(store.hasMaintenanceWork());
            assertTrue(store.claimDueOccurrences(second, 10).isEmpty());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void offersOnlyCommittedRunsBeforeClaimingTheNextOccurrence() {
        Instant first = now.plusSeconds(1);
        Instant second = first.plusSeconds(1);
        String id = scheduled("FIXED_RATE", null, 1000L, first);
        assertTrue(store.saveOccurrenceWindow(id, first, List.of(first, second), second.plusSeconds(1),
                now, scheduleScope(id)));
        var offers = new java.util.ArrayList<RunData>();
        var claimed = store.claimDueOccurrences(second, 10, null, run -> {
            assertFalse(org.springframework.transaction.support.TransactionSynchronizationManager
                    .isActualTransactionActive());
            offers.add(run);
            assertEquals(offers.size(), jdbc.queryForObject(
                    "SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? AND status='TRIGGERED'",
                    Integer.class, id));
        });
        assertEquals(2, offers.size());
        assertEquals(claimed, offers);
        assertTrue(store.claimDueOccurrences(second, 10, null, run -> fail("duplicate offer")).isEmpty());
    }

    @Test
    void duplicateWindowsAreUniqueAndConcurrentScannersCreateOneRun() throws Exception {
        Instant fireTime = now.plusSeconds(1);
        String scheduleId = scheduled("FIXED_RATE", null, 1000L, fireTime);
        assertTrue(store.saveOccurrenceWindow(scheduleId, fireTime, List.of(fireTime), fireTime.plusSeconds(1), now, scheduleScope(scheduleId)));
        assertFalse(store.saveOccurrenceWindow(scheduleId, fireTime, List.of(fireTime), fireTime.plusSeconds(1), now, scheduleScope(scheduleId)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? AND fire_time_ms=?",
                Integer.class, scheduleId, fireTime.toEpochMilli()));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=?",
                Integer.class, scheduleId));
        assertThrows(DataIntegrityViolationException.class, () -> jdbc.update("""
                INSERT INTO ast_occurrences(id, schedule_id, fire_time_ms, status, created_at_ms, bucket_id)
                VALUES (?, ?, ?, 'WAITING', ?, 0)
                """, UUID.randomUUID().toString(), scheduleId, fireTime.toEpochMilli(), now.toEpochMilli()));

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger claimedRuns = new AtomicInteger();
        var pool = Executors.newFixedThreadPool(2);
        try {
            for (int index = 0; index < 2; index++) {
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        assertTrue(start.await(5, TimeUnit.SECONDS));
                        List<RunData> runs = store.claimDueOccurrences(fireTime, 10);
                        for (RunData run : runs) {
                            if (run.getOccurrenceId() != null && scheduleId.equals(jdbc.queryForObject(
                                    "SELECT schedule_id FROM ast_occurrences WHERE id=?", String.class,
                                    run.getOccurrenceId()))) {
                                claimedRuns.incrementAndGet();
                            }
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                });
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
        assertEquals(1, claimedRuns.get());
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id IN "
                + "(SELECT id FROM ast_occurrences WHERE schedule_id=?)", Integer.class, scheduleId));
        assertEquals("TRIGGERED", jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE schedule_id=?",
                String.class, scheduleId));
    }

    @Test
    void fixedDelayCreatesItsNextOccurrenceOnlyAfterRunCompletes() {
        Instant fireTime = now.plusSeconds(1);
        String scheduleId = scheduled("FIXED_DELAY", null, 3000L, fireTime);
        assertTrue(store.saveOccurrenceWindow(scheduleId, fireTime, List.of(fireTime), fireTime, now, scheduleScope(scheduleId)));
        RunData run = store.claimDueOccurrences(fireTime, 1).get(0);
        assertEquals(1, run.getRevision());
        assertNotNull(run.getOccurrenceId());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? AND status='WAITING'",
                Integer.class, scheduleId));

        TaskData task = run.getJobs().get(0).getTasks().get(0);
        assertTrue(TaskEvents.assign(store, task.getId(), "worker", fireTime));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", fireTime));
        Instant completed = fireTime.plusSeconds(4);
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), "worker", true, "{}", null, null, completed));
        assertEquals(1, store.consumeScheduleFeedback(10));

        assertEquals(completed.plusMillis(3000).toEpochMilli(), jdbc.queryForObject(
                "SELECT next_fire_time_ms FROM ast_schedules WHERE id=?", Long.class, scheduleId));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? "
                + "AND fire_time_ms=? AND status='WAITING'", Integer.class, scheduleId,
                completed.plusMillis(3000).toEpochMilli()));
    }

    @Test
    void pauseStopsClaimsAndRepublishKeepsExistingRunOnItsOriginalRevision() {
        Instant fireTime = now.plusSeconds(1);
        String scheduleId = scheduled("FIXED_RATE", null, 1000L, fireTime);
        assertTrue(store.saveOccurrenceWindow(scheduleId, fireTime, List.of(fireTime), fireTime.plusSeconds(1), now, scheduleScope(scheduleId)));
        String triggerId = jdbc.queryForObject("SELECT trigger_id FROM ast_schedules WHERE id=?", String.class, scheduleId);
        store.setEnabled(triggerId, false, now);
        assertTrue(store.claimDueOccurrences(fireTime, 10).isEmpty());

        store.setEnabled(triggerId, true, now);
        RunData run = store.claimDueOccurrences(fireTime, 10).get(0);
        store.saveDraft(triggerId, "{\"applicationName\":\"app\",\"executorName\":\"next\"}", now);
        Instant nextTime = fireTime.plusSeconds(10);
        assertEquals(2, store.publishScheduled(triggerId,
                draft -> new ScheduleDefinition("FIXED_RATE", null, "UTC", 1000L, 0L, nextTime), now));

        assertEquals(1, store.getRun(run.getId()).getRevision());
        assertTrue(store.getRun(run.getId()).getConfiguration().contains("exec"));
        assertFalse(jdbc.queryForObject("SELECT enabled FROM ast_schedules WHERE id=?", Boolean.class, scheduleId));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? "
                + "AND status='WAITING'", Integer.class, scheduleId));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? "
                + "AND status='TRIGGERED'", Integer.class, scheduleId));
    }

    @Test
    void failedRunCreationRollsBackOccurrenceClaim() {
        Instant fireTime = now.plusSeconds(1);
        String scheduleId = scheduled("FIXED_RATE", null, 1000L, fireTime);
        store.saveOccurrenceWindow(scheduleId, fireTime, List.of(fireTime), fireTime.plusSeconds(1), now, scheduleScope(scheduleId));
        jdbc.execute("CREATE TRIGGER ast_m6_fail_job BEFORE INSERT ON ast_jobs "
                + "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='M6 rollback test'");
        try {
            assertThrows(RuntimeException.class, () -> store.claimDueOccurrences(fireTime, 1));
        } finally {
            jdbc.execute("DROP TRIGGER ast_m6_fail_job");
        }
        assertEquals("WAITING", jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE schedule_id=?",
                String.class, scheduleId));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id IN "
                + "(SELECT id FROM ast_occurrences WHERE schedule_id=?)", Integer.class, scheduleId));
    }

    @Test
    void concurrentBroadcastCompletionCreatesOneFixedDelayFeedbackAndDuplicateCannotMoveIt() throws Exception {
        Instant fire = now.plusSeconds(1);
        String scheduleId = scheduled("FIXED_DELAY", null, 3000L, fire);
        store.saveOccurrenceWindow(scheduleId, fire, List.of(fire), null, now, scheduleScope(scheduleId));
        RunData run = store.claimDueOccurrences(fire, 10, ignored -> List.of("worker-a", "worker-b")).get(0);
        List<TaskData> assigned = new ArrayList<>();
        for (TaskData initial : run.getJobs().get(0).getTasks()) {
            assertTrue(TaskEvents.assign(store, initial.getId(), initial.getTargetWorkerId(), fire));
            assertTrue(TaskEvents.started(store, initial.getId(), initial.getJobId(), initial.getTargetWorkerId(), fire));
            assigned.add(TaskEvents.snapshot(store, initial.getId()));
        }
        Instant completed = fire.plusSeconds(1);
        var pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<java.util.concurrent.Future<TaskTransitionResult>> results = new ArrayList<>();
            for (TaskData identity : assigned) {
                results.add(pool.submit(() -> {
                    start.await();
                    return store.applyTaskEvent(TaskEvent.report(TaskEvent.Type.SUCCESS, identity.getId(),
                            identity.getJobId(), identity.getExecutionId(), identity.getCurrentAttemptNo(), Math.max(1, identity.getLastFencingToken()),
                            identity.getWorkerId(), completed, "{}", null, null, false, null).withScope(run.getScope()));
                }));
            }
            start.countDown();
            for (var result : results) {
                assertTrue(result.get(10, TimeUnit.SECONDS).isApplied());
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals("SUCCESS", store.getRun(run.getId()).getStatus());
        assertEquals(completed, store.getRun(run.getId()).getFinishedTime());
        assertEquals(1, store.consumeScheduleFeedback(10));
        long next = completed.plusMillis(3000).toEpochMilli();
        assertEquals(next, jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE id=?",
                Long.class, scheduleId));
        for (TaskData identity : assigned) {
            TaskData before = TaskEvents.snapshot(store, identity.getId());
            TaskTransitionResult duplicate = store.applyTaskEvent(TaskEvent.report(TaskEvent.Type.SUCCESS,
                    identity.getId(), identity.getJobId(), identity.getExecutionId(), identity.getCurrentAttemptNo(), Math.max(1, identity.getLastFencingToken()),
                    identity.getWorkerId(), completed.plusSeconds(30), "{}", null, null, false, null).withScope(run.getScope()));
            assertEquals(TransitionDisposition.DUPLICATE, duplicate.getDisposition());
            assertEquals(before.getVersion(), TaskEvents.snapshot(store, identity.getId()).getVersion());
        }
        assertEquals(next, jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE id=?",
                Long.class, scheduleId));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=? "
                + "AND status='WAITING' AND fire_time_ms=?", Integer.class, scheduleId, next));
    }

    @Test
    void broadcastCreatesFixedTargetsAndAggregatesOnlyAfterEveryTaskCompletes() {
        String trigger = store.createTrigger("broadcast-" + UUID.randomUUID(), now);
        scheduledTriggerIds.add(trigger);
        store.saveDraft(trigger, "{\"applicationName\":\"app\",\"executorName\":\"exec\","
                + "\"executionMode\":\"BROADCAST\"}", now);
        store.publish(trigger, draft -> {}, now);
        store.setEnabled(trigger, true, now);

        RunData run = store.createRun(trigger, now, ignored -> List.of("worker-b", "worker-a", "worker-b"));

        List<TaskData> tasks = run.getJobs().get(0).getTasks();
        assertEquals(List.of("worker-a", "worker-b"), tasks.stream().map(TaskData::getTargetWorkerId).toList());
        assertEquals("READY", run.getStatus());
        TaskData first = tasks.get(0);
        TaskData second = tasks.get(1);
        assertTrue(TaskEvents.assign(store, first.getId(), "worker-a", now));
        assertFalse(TaskEvents.assign(store, second.getId(), "other-worker", now));
        assertTrue(TaskEvents.started(store, first.getId(), first.getJobId(), "worker-a", now));
        assertTrue(TaskEvents.finish(store, first.getId(), first.getJobId(), "worker-a", true, "1", null, null, now));
        assertEquals("READY", store.getRun(run.getId()).getStatus());
        assertTrue(TaskEvents.assign(store, second.getId(), "worker-b", now));
        assertTrue(TaskEvents.started(store, second.getId(), second.getJobId(), "worker-b", now));
        assertTrue(TaskEvents.finish(store, second.getId(), second.getJobId(), "worker-b", true, "2", null, null, now));
        assertEquals("SUCCESS", store.getRun(run.getId()).getStatus());

        assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(
                "UPDATE ast_tasks SET target_worker_id='worker-a' WHERE id=?", second.getId()));
    }

    @Test
    void emptyBroadcastSnapshotFailsRunWithoutCreatingTasks() {
        String trigger = store.createTrigger("broadcast-empty-" + UUID.randomUUID(), now);
        scheduledTriggerIds.add(trigger);
        store.saveDraft(trigger, "{\"applicationName\":\"app\",\"executorName\":\"exec\","
                + "\"executionMode\":\"BROADCAST\"}", now);
        store.publish(trigger, draft -> {}, now);
        store.setEnabled(trigger, true, now);

        RunData run = store.createRun(trigger, now, ignored -> List.of());

        assertEquals("FAILED", run.getStatus());
        assertEquals("FAILED", run.getJobs().get(0).getStatus());
        assertTrue(run.getJobs().get(0).getTasks().isEmpty());
        assertNotNull(run.getFinishedTime());
    }

    @Test
    void broadcastRetryKeepsItsTargetAndKnownFailureWaitsForSibling() {
        String trigger = store.createTrigger("broadcast-retry-" + UUID.randomUUID(), now);
        scheduledTriggerIds.add(trigger);
        store.saveDraft(trigger, "{\"applicationName\":\"app\",\"executorName\":\"exec\","
                + "\"executionMode\":\"BROADCAST\",\"retry\":{\"maxRetry\":1,"
                + "\"retryIntervalMillis\":1000}}", now);
        store.publish(trigger, draft -> {}, now);
        store.setEnabled(trigger, true, now);
        RunData run = store.createRun(trigger, now, ignored -> List.of("worker-a", "worker-b"));
        TaskData retrying = run.getJobs().get(0).getTasks().get(0);
        TaskData sibling = run.getJobs().get(0).getTasks().get(1);

        assertTrue(TaskEvents.assign(store, retrying.getId(), "worker-a", now));
        assertTrue(TaskEvents.started(store, retrying.getId(), retrying.getJobId(), "worker-a", now));
        assertTrue(TaskEvents.finish(store, retrying.getId(), retrying.getJobId(), "worker-a", false,
                null, "known failure", null, now.plusMillis(1)));
        assertTrue(TaskEvents.assign(store, sibling.getId(), "worker-b", now));
        assertTrue(TaskEvents.started(store, sibling.getId(), sibling.getJobId(), "worker-b", now));
        assertTrue(TaskEvents.finish(store, sibling.getId(), sibling.getJobId(), "worker-b", true,
                "\"sibling\"", null, null, now.plusMillis(2)));
        assertEquals("RETRY_WAIT", store.getRun(run.getId()).getStatus());

        RunData released = TaskEvents.dueRetryRuns(store, now.plusMillis(1001), 10).get(0);
        TaskData readyRetry = released.getJobs().get(0).getTasks().get(0);
        assertEquals(retrying.getId(), readyRetry.getId());
        assertEquals("worker-a", readyRetry.getTargetWorkerId());
        assertEquals("SUCCESS", released.getJobs().get(0).getTasks().get(1).getStatus());
        assertFalse(TaskEvents.assign(store, readyRetry.getId(), "worker-b", now.plusMillis(1001)));
        assertTrue(TaskEvents.assign(store, readyRetry.getId(), "worker-a", now.plusMillis(1001)));
        assertTrue(TaskEvents.started(store, readyRetry.getId(), readyRetry.getJobId(), "worker-a", now.plusMillis(1001)));
        assertTrue(TaskEvents.finish(store, readyRetry.getId(), readyRetry.getJobId(), "worker-a", false,
                null, "retry exhausted", null, now.plusMillis(1002)));
        assertEquals("FAILED", store.getRun(run.getId()).getStatus());
        assertEquals("SUCCESS", store.getRun(run.getId()).getJobs().get(0).getTasks().get(1).getStatus());
    }

    @Test
    void unknownBroadcastOutcomeSurfacesImmediatelyWithoutFinishingRun() {
        String trigger = store.createTrigger("broadcast-unknown-" + UUID.randomUUID(), now);
        scheduledTriggerIds.add(trigger);
        store.saveDraft(trigger, "{\"applicationName\":\"app\",\"executorName\":\"exec\","
                + "\"executionMode\":\"BROADCAST\"}", now);
        store.publish(trigger, draft -> {}, now);
        store.setEnabled(trigger, true, now);
        RunData run = store.createRun(trigger, now, ignored -> List.of("worker-a", "worker-b"));
        TaskData uncertain = run.getJobs().get(0).getTasks().get(0);
        TaskData sibling = run.getJobs().get(0).getTasks().get(1);

        assertTrue(TaskEvents.assign(store, uncertain.getId(), "worker-a", now));
        TaskEvents.uncertain(store, uncertain.getId(), "network outcome unknown", now.plusMillis(1));

        RunData unknown = store.getRun(run.getId());
        assertEquals("UNKNOWN", unknown.getStatus());
        assertNull(unknown.getFinishedTime());
        assertEquals("READY", unknown.getJobs().get(0).getTasks().get(1).getStatus());
        assertTrue(TaskEvents.assign(store, sibling.getId(), "worker-b", now.plusMillis(2)));
        assertTrue(TaskEvents.started(store, sibling.getId(), sibling.getJobId(), "worker-b", now.plusMillis(2)));
        assertTrue(TaskEvents.finish(store, sibling.getId(), sibling.getJobId(), "worker-b", true,
                "\"late sibling success\"", null, null, now.plusMillis(3)));
        assertEquals("UNKNOWN", store.getRun(run.getId()).getStatus());
        assertNull(store.getRun(run.getId()).getFinishedTime());
    }

    @Test
    void workflowDiamondReleasesJoinOnceAndWaitsForEverySink() throws Exception {
        String workflowId = store.createWorkflow("diamond", "workflow test", now);
        workflowIds.add(workflowId);
        String configuration = workflowConfiguration();
        store.saveWorkflowDraft(workflowId, configuration, now);
        assertEquals(1, store.publishWorkflow(workflowId, ignored -> {}, now));

        String triggerId = store.createTrigger("workflow-trigger", now);
        scheduledTriggerIds.add(triggerId);
        store.saveDraft(triggerId, workflowTrigger(workflowId, 1), now);
        store.publish(triggerId, ignored -> {}, now);
        store.setEnabled(triggerId, true, now);
        RunData run = store.createRun(triggerId, now);

        assertEquals("SUCCESS", job(run, "start").getStatus());
        assertEquals("READY", job(run, "left").getStatus());
        assertEquals("READY", job(run, "right").getStatus());
        assertEquals("WAITING", job(run, "join").getStatus());
        assertEquals("READY", run.getStatus());

        TaskData left = job(run, "left").getTasks().get(0);
        TaskData right = job(run, "right").getTasks().get(0);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch finish = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> finishTask(left, "worker-left", ready, finish));
            var second = pool.submit(() -> finishTask(right, "worker-right", ready, finish));
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            finish.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        RunData afterJoin = store.getRun(run.getId());
        assertEquals(1, afterJoin.getJobs().stream().filter(value -> "join".equals(value.getNodeKey())).count());
        assertEquals("READY", job(afterJoin, "join").getStatus(), afterJoin.getJobs().stream()
                .map(value -> value.getNodeKey() + "=" + value.getStatus()).toList().toString());
        assertEquals("READY", afterJoin.getStatus());
        assertEquals("WAITING", job(afterJoin, "end-a").getStatus());

        finishTask(job(afterJoin, "join").getTasks().get(0), "worker-join", new CountDownLatch(0),
                new CountDownLatch(0));
        RunData beforeSecondSink = store.getRun(run.getId());
        assertEquals("SUCCESS", job(beforeSecondSink, "end-b").getStatus());
        assertEquals("READY", beforeSecondSink.getStatus());
        assertNull(beforeSecondSink.getFinishedTime());
        assertEquals("READY", job(beforeSecondSink, "sink-a").getStatus());
        assertEquals("WAITING", job(beforeSecondSink, "end-a").getStatus());

        finishTask(job(beforeSecondSink, "sink-a").getTasks().get(0), "worker-sink-a",
                new CountDownLatch(0), new CountDownLatch(0));
        RunData completed = store.getRun(run.getId());
        assertEquals("SUCCESS", completed.getStatus());
        assertEquals("SUCCESS", job(completed, "end-a").getStatus());
        assertEquals("SUCCESS", job(completed, "end-b").getStatus());
        assertTrue(TaskEvents.finish(store, job(completed, "sink-a").getTasks().get(0).getId(),
                job(completed, "sink-a").getId(), "worker-sink-a", true, "{}", null, null,
                now.plusSeconds(2)));
        assertEquals("SUCCESS", store.getRun(run.getId()).getStatus());
    }

    @Test
    void workflowFailureBlocksOnlyDependentBranchAndWaitsForIndependentBranch() {
        String workflowId = createWorkflow("failure-branch");
        String triggerId = createWorkflowTrigger(workflowId);
        RunData run = store.createRun(triggerId, now);
        TaskData failed = job(run, "left").getTasks().get(0);
        TaskData independent = job(run, "right").getTasks().get(0);
        failTask(failed, "worker-left");

        RunData partial = store.getRun(run.getId());
        assertEquals("READY", partial.getStatus());
        assertEquals("WAITING", job(partial, "join").getStatus());
        assertEquals("READY", job(partial, "right").getStatus());

        finishTask(independent, "worker-right", new CountDownLatch(0), new CountDownLatch(0));
        RunData completed = store.getRun(run.getId());
        assertEquals("FAILED", completed.getStatus());
        assertEquals("BLOCKED", job(completed, "join").getStatus());
        assertEquals("SUCCESS", job(completed, "end-right").getStatus());
        assertNotNull(completed.getFinishedTime(), "Run finishes when the final independent branch converges");
    }

    @Test
    void workflowTriggerPinsAnOlderPublishedWorkflowRevision() {
        String workflowId = createWorkflow("revision-pin");
        String triggerId = createWorkflowTrigger(workflowId);

        store.saveWorkflowDraft(workflowId, workflowConfiguration(), now.plusSeconds(1));
        assertEquals(2, store.publishWorkflow(workflowId, ignored -> {}, now.plusSeconds(1)));
        RunData run = store.createRun(triggerId, now.plusSeconds(2));

        assertEquals(workflowId, run.getWorkflowId());
        assertEquals(1, run.getWorkflowRevision());
        assertNotNull(findJob(run, "left"));
    }

    @Test
    void workflowExecutorRetryUsesTheNodeConfiguration() {
        String workflowId = store.createWorkflow("node retry", "workflow test", now);
        workflowIds.add(workflowId);
        String configuration = workflowConfiguration().replace(
                "\"executorName\":\"exec\"}",
                "\"executorName\":\"exec\",\"retry\":{\"maxRetry\":1,\"retryIntervalMillis\":50}}");
        store.saveWorkflowDraft(workflowId, configuration, now);
        store.publishWorkflow(workflowId, ignored -> {}, now);
        String triggerId = createWorkflowTrigger(workflowId);
        RunData run = store.createRun(triggerId, now);
        TaskData first = job(run, "left").getTasks().get(0);

        failTask(first, "worker-left");
        RunData retryWaiting = store.getRun(run.getId());
        assertEquals("RETRY_WAIT", job(retryWaiting, "left").getStatus());
        assertEquals("RETRY_WAIT", job(retryWaiting, "left").getTasks().get(0).getStatus());
        assertEquals(1, job(retryWaiting, "left").getTasks().get(0).getRetryCount());

        List<RunData> released = TaskEvents.dueRetryRuns(store, now.plusMillis(1051), 16);
        assertTrue(released.stream().anyMatch(value -> value.getId().equals(run.getId())));
        RunData ready = store.getRun(run.getId());
        assertEquals("RETRY_WAIT", job(ready, "left").getStatus());
        TaskData second = job(ready, "left").getTasks().get(0);
        assertEquals(first.getId(), second.getId());
        assertTrue(TaskEvents.assign(store, second.getId(), "worker-left-2", now.plusMillis(1052)));
        assertTrue(TaskEvents.started(store, second.getId(), second.getJobId(), "worker-left-2", now.plusMillis(1053)));
        assertTrue(TaskEvents.finish(store, second.getId(), second.getJobId(), "worker-left-2", true,
                "{}", null, null, now.plusMillis(1054)));
        assertEquals("SUCCESS", job(store.getRun(run.getId()), "left").getStatus());
    }

    @Test
    void immediateWorkflowCompletionFeedsItsFixedDelaySchedule() {
        String workflowId = store.createWorkflow("immediate", "start to end only", now);
        workflowIds.add(workflowId);
        String immediateGraph = "{\"nodes\":[{\"nodeKey\":\"start\",\"type\":\"START\"},"
                + "{\"nodeKey\":\"end\",\"type\":\"END\"}],\"edges\":["
                + "{\"sourceNodeKey\":\"start\",\"targetNodeKey\":\"end\"}]}";
        store.saveWorkflowDraft(workflowId, immediateGraph, now);
        store.publishWorkflow(workflowId, ignored -> {}, now);

        String triggerId = store.createTrigger("immediate-workflow-" + UUID.randomUUID(), now);
        scheduledTriggerIds.add(triggerId);
        store.saveDraft(triggerId, "{\"targetType\":\"WORKFLOW\",\"workflowId\":\"" + workflowId
                + "\",\"workflowRevision\":1,\"schedule\":{\"type\":\"FIXED_DELAY\","
                + "\"intervalMillis\":1000}}", now);
        store.publishScheduled(triggerId, ignored -> new ScheduleDefinition(
                "FIXED_DELAY", null, "UTC", 1000L, 0L, now), now);
        store.setEnabled(triggerId, true, now);
        String scheduleId = jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=?",
                String.class, triggerId);
        Instant fireTime = now.plusMillis(1000);
        store.saveOccurrenceWindow(scheduleId, now, List.of(now), now.plusMillis(1000), now, scheduleScope(scheduleId));

        List<RunData> runs = store.claimDueOccurrences(now, 1);

        assertEquals(1, runs.size());
        assertEquals("SUCCESS", runs.get(0).getStatus());
        assertEquals(1, store.consumeScheduleFeedback(10));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences "
                + "WHERE schedule_id=? AND fire_time_ms=? AND status='WAITING'",
                Integer.class, scheduleId, fireTime.toEpochMilli()));
    }

    private String createWorkflow(String name) {
        String id = store.createWorkflow(name, "workflow test", now);
        workflowIds.add(id);
        store.saveWorkflowDraft(id, workflowConfiguration(), now);
        assertEquals(1, store.publishWorkflow(id, ignored -> {}, now));
        return id;
    }

    private String createWorkflowTrigger(String workflowId) {
        String triggerId = store.createTrigger("workflow-trigger-" + UUID.randomUUID(), now);
        scheduledTriggerIds.add(triggerId);
        store.saveDraft(triggerId, workflowTrigger(workflowId, 1), now);
        store.publish(triggerId, ignored -> {}, now);
        store.setEnabled(triggerId, true, now);
        return triggerId;
    }

    private void failTask(TaskData task, String workerId) {
        assertTrue(TaskEvents.assign(store, task.getId(), workerId, now));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), workerId, now));
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), workerId, false, null, "known failure", null,
                now.plusSeconds(1)));
    }

    private void finishTask(TaskData task, String workerId, CountDownLatch ready, CountDownLatch finish) {
        assertTrue(TaskEvents.assign(store, task.getId(), workerId, now));
        assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), workerId, now));
        ready.countDown();
        try {
            finish.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
        assertTrue(TaskEvents.finish(store, task.getId(), task.getJobId(), workerId, true, "{}", null, null,
                now.plusSeconds(1)));
    }

    private JobData job(RunData run, String nodeKey) {
        JobData found = findJob(run, nodeKey);
        assertNotNull(found, "missing node Job " + nodeKey);
        return found;
    }

    private JobData findJob(RunData run, String nodeKey) {
        return run.getJobs().stream().filter(value -> nodeKey.equals(value.getNodeKey())).findFirst().orElse(null);
    }

    private String workflowTrigger(String workflowId, int revision) {
        return "{\"targetType\":\"WORKFLOW\",\"workflowId\":\"" + workflowId
                + "\",\"workflowRevision\":" + revision
                + ",\"schedule\":{\"type\":\"MANUAL\"}}";
    }

    private String workflowConfiguration() {
        return "{\"nodes\":["
                + "{\"nodeKey\":\"start\",\"type\":\"START\"},"
                + "{\"nodeKey\":\"left\",\"type\":\"EXECUTOR\",\"executor\":{\"applicationName\":\"app\",\"executorName\":\"exec\"}},"
                + "{\"nodeKey\":\"right\",\"type\":\"EXECUTOR\",\"executor\":{\"applicationName\":\"app\",\"executorName\":\"exec\"}},"
                + "{\"nodeKey\":\"join\",\"type\":\"EXECUTOR\",\"executor\":{\"applicationName\":\"app\",\"executorName\":\"exec\"}},"
                + "{\"nodeKey\":\"sink-a\",\"type\":\"EXECUTOR\",\"executor\":{\"applicationName\":\"app\",\"executorName\":\"exec\"}},"
                + "{\"nodeKey\":\"end-right\",\"type\":\"END\"},"
                + "{\"nodeKey\":\"end-a\",\"type\":\"END\"},"
                + "{\"nodeKey\":\"end-b\",\"type\":\"END\"}],\"edges\":["
                + "{\"sourceNodeKey\":\"start\",\"targetNodeKey\":\"left\"},"
                + "{\"sourceNodeKey\":\"start\",\"targetNodeKey\":\"right\"},"
                + "{\"sourceNodeKey\":\"left\",\"targetNodeKey\":\"join\"},"
                + "{\"sourceNodeKey\":\"right\",\"targetNodeKey\":\"join\"},"
                + "{\"sourceNodeKey\":\"right\",\"targetNodeKey\":\"end-right\"},"
                + "{\"sourceNodeKey\":\"join\",\"targetNodeKey\":\"sink-a\"},"
                + "{\"sourceNodeKey\":\"sink-a\",\"targetNodeKey\":\"end-a\"},"
                + "{\"sourceNodeKey\":\"left\",\"targetNodeKey\":\"end-b\"}]}";
    }

    private String scheduled(String type, String cron, Long intervalMillis, Instant fireTime) {
        String trigger = store.createTrigger("scheduled-" + UUID.randomUUID(), now);
        scheduledTriggerIds.add(trigger);
        store.saveDraft(trigger, "{\"applicationName\":\"app\",\"executorName\":\"exec\"}", now);
        store.publishScheduled(trigger, draft -> new ScheduleDefinition(type, cron, "UTC", intervalMillis, 0L, fireTime), now);
        store.setEnabled(trigger, true, now);
        return jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=?", String.class, trigger);
    }

    private RunData ready() {
        String id = store.createTrigger("test", now);
        store.saveDraft(id, "{}", now);
        store.publish(id, draft -> {}, now);
        store.setEnabled(id, true, now);
        return store.createRun(id, now);
    }

    private RunData readyWithRetry(int maxRetry, long intervalMillis, long timeoutMillis) {
        String id = store.createTrigger("retry-test", now);
        scheduledTriggerIds.add(id);
        store.saveDraft(id, "{\"applicationName\":\"app\",\"executorName\":\"exec\","
                + "\"timeoutMillis\":" + timeoutMillis + ",\"retry\":{\"maxRetry\":" + maxRetry
                + ",\"retryIntervalMillis\":" + intervalMillis + "}}", now);
        store.publish(id, draft -> {}, now);
        store.setEnabled(id, true, now);
        return store.createRun(id, now);
    }
}
