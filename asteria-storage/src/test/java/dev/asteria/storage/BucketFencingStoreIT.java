package dev.asteria.storage;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Instant;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BucketFencingStoreIT {
    private JdbcTemplate admin;
    private JdbcTemplate jdbc;
    private String schema;
    private JdbcTaskStore legacyStore;
    private DriverManagerDataSource source;

    @BeforeEach
    void createDatabase() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "Real MySQL URL is required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        schema = "p4m2_fencing_" + UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema);
        int query = url.indexOf('?');
        String base = query < 0 ? url : url.substring(0, query);
        String suffix = query < 0 ? "" : url.substring(query);
        source = new DriverManagerDataSource(
                base.substring(0, base.lastIndexOf('/') + 1) + schema + suffix, user, password);
        jdbc = new JdbcTemplate(source);
        Flyway.configure().dataSource(source).load().migrate();
        new JdbcBucketStore(source).initialize(64, List.of("broker"));
        legacyStore = new JdbcTaskStore(source, "broker");
    }

    @AfterEach
    void dropDatabase() {
        if (admin != null && schema != null) {
            admin.execute("DROP DATABASE " + schema);
        }
    }

    @Test
    void storeWithoutBrokerSessionCannotWriteTrigger() {
        assertThrows(RuntimeException.class, () -> legacyStore.createTrigger("unauthorized", Instant.now()));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_triggers", Integer.class));
    }

    @Test
    void restartingDrainingOwnerRebindsThePendingTransferEpoch() {
        JdbcBucketStore buckets = new JdbcBucketStore(source);
        JdbcBucketOwnershipRepository ownership = new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(30));
        String transferId = UUID.randomUUID().toString();
        long oldEpoch;
        try (BrokerSession first = buckets.openSession("broker", "broker")) {
            BucketData grant = ownership.bindInitialOwnership(ownership.getOwnership(0), first).getOwnership();
            oldEpoch = grant.getEpoch();
            jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,"
                            + "status,created_at_ms,source_epoch) VALUES (?,0,'broker','target','DRAINING',?,?)",
                    transferId, Instant.now().toEpochMilli(), oldEpoch);
            jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id=?,lease_expire_at_ms=0 WHERE id=0", transferId);
        }
        try (BrokerSession restarted = buckets.openSession("broker", "broker")) {
            BucketData grant = ownership.startupAcquire(ownership.getOwnership(0), restarted).getOwnership();
            assertEquals("DRAINING", grant.getState());
            assertEquals(oldEpoch + 1, grant.getEpoch());
            assertEquals(Long.valueOf(grant.getEpoch()), jdbc.queryForObject(
                    "SELECT source_epoch FROM ast_bucket_transfers WHERE id=?", Long.class, transferId));
            BucketWriteScope scope = new BucketWriteScope(0, "broker", restarted.getInstanceId(), grant.getEpoch());
            BucketAuthorization authorization = new BucketAuthorization() {
                public Optional<BucketWriteScope> currentScope(int bucketId) {
                    return bucketId == 0 ? Optional.of(scope) : Optional.empty();
                }

                public boolean isCurrent(BucketWriteScope candidate) {
                    return scope.sameGrant(candidate);
                }
            };
            JdbcTaskStore store = new JdbcTaskStore(source, restarted, authorization, Duration.ofSeconds(30));
            org.junit.jupiter.api.Assertions.assertTrue(store.recoverOwnedBucket(scope));
            assertEquals("CANCELLED", buckets.cancelTransfer(transferId, Instant.now(), scope, restarted, authorization)
                    .getStatus());
        }
    }

    @Test
    void recoveryCommitsBoundedBatchesAndRenewsBetweenThem() {
        JdbcBucketStore buckets = new JdbcBucketStore(source);
        JdbcBucketOwnershipRepository ownership = new JdbcBucketOwnershipRepository(source, Duration.ofMinutes(2));
        AtomicReference<BucketWriteScope> current = new AtomicReference<>();
        BucketAuthorization authorization = new BucketAuthorization() {
            public Optional<BucketWriteScope> currentScope(int bucketId) {
                BucketWriteScope scope = current.get();
                return scope != null && scope.getBucketId() == bucketId ? Optional.of(scope) : Optional.empty();
            }

            public boolean isCurrent(BucketWriteScope scope) {
                return scope != null && scope.sameGrant(current.get());
            }
        };
        String runId;
        int bucketId;
        try (BrokerSession first = buckets.openSession("broker", "broker")) {
            JdbcTaskStore store = new JdbcTaskStore(source, first, authorization, Duration.ofMinutes(2));
            Instant now = Instant.now();
            String trigger = store.createTrigger("large-broadcast", now);
            bucketId = buckets.bucketFor(trigger);
            BucketData initial = ownership.bindInitialOwnership(ownership.getOwnership(bucketId), first).getOwnership();
            BucketWriteScope scope = new BucketWriteScope(bucketId, "broker", first.getInstanceId(), initial.getEpoch());
            assertTrue(ownership.activate(scope, first).isApplied());
            current.set(scope);
            store.saveDraft(trigger, "{}", now);
            store.publish(trigger, ignored -> { }, now);
            store.setEnabled(trigger, true, now);
            List<String> targets = java.util.stream.IntStream.range(0, 17).mapToObj(index -> "worker-" + index).toList();
            RunData run = store.createRun(trigger, now, ignored -> targets);
            runId = run.getId();
            for (TaskData task : run.getJobs().get(0).getTasks()) {
                assertEquals(TransitionDisposition.APPLIED, store.applyTaskEvent(TaskEvent.local(
                        TaskEvent.Type.PREPARE_DISPATCH, task, task.getTargetWorkerId(), now, null).withScope(scope))
                        .getDisposition());
            }
        }
        jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms=0 WHERE id=?", bucketId);
        try (BrokerSession restarted = buckets.openSession("broker", "broker")) {
            BucketData grant = ownership.startupAcquire(ownership.getOwnership(bucketId), restarted).getOwnership();
            BucketWriteScope scope = new BucketWriteScope(bucketId, "broker", restarted.getInstanceId(), grant.getEpoch());
            current.set(scope);
            JdbcTaskStore store = new JdbcTaskStore(source, restarted, authorization, Duration.ofMinutes(2));

            assertFalse(store.recoverOwnedBucket(scope), "More than 16 active Tasks require another batch");
            assertEquals(16, jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                    + "WHERE j.run_id=? AND t.status='UNKNOWN'", Integer.class, runId));
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                    + "WHERE j.run_id=? AND t.status='DISPATCHING'", Integer.class, runId));
            jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms="
                    + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)+5000 WHERE id=?", bucketId);
            long beforeRenewal = ownership.getOwnership(bucketId).getLeaseExpireAt().toEpochMilli();
            assertTrue(ownership.renew(bucketId, restarted, scope.getEpoch()).isApplied());
            assertTrue(ownership.getOwnership(bucketId).getLeaseExpireAt().toEpochMilli() > beforeRenewal);
            assertEquals(16, jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                    + "WHERE j.run_id=? AND t.status='UNKNOWN'", Integer.class, runId), "First batch remains committed");
            assertTrue(store.recoverOwnedBucket(scope));
            assertEquals(17, jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                    + "WHERE j.run_id=? AND t.status='UNKNOWN'", Integer.class, runId));
            assertEquals(17, jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id "
                    + "JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id=? AND a.status='UNKNOWN'", Integer.class, runId));
            assertTrue(ownership.activate(scope, restarted).isApplied());
        }
    }

    @Test
    void queuedTaskEventCannotBeResignedAfterBucketEpochChanges() {
        JdbcBucketStore buckets = new JdbcBucketStore(source);
        try (BrokerSession session = buckets.openSession("broker", "broker")) {
            AtomicReference<BucketWriteScope> current = new AtomicReference<>();
            BucketAuthorization authorization = new BucketAuthorization() {
                @Override
                public Optional<BucketWriteScope> currentScope(int bucketId) {
                    BucketWriteScope scope = current.get();
                    return scope != null && scope.getBucketId() == bucketId ? Optional.of(scope) : Optional.empty();
                }

                @Override
                public boolean isCurrent(BucketWriteScope scope) {
                    return scope != null && scope.sameGrant(current.get());
                }
            };
            JdbcTaskStore store = new JdbcTaskStore(source, session, authorization, Duration.ofSeconds(30));
            Instant now = Instant.now();
            String trigger = store.createTrigger("fenced", now);
            int bucketId = buckets.bucketFor(trigger);
            JdbcBucketOwnershipRepository ownership = new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(30));
            BucketData grant = ownership.bindInitialOwnership(ownership.getOwnership(bucketId), session).getOwnership();
            BucketWriteScope original = new BucketWriteScope(bucketId, "broker", session.getInstanceId(), grant.getEpoch());
            jdbc.update("UPDATE ast_buckets SET state='ACTIVE' WHERE id=?", bucketId);
            current.set(original);
            store.saveDraft(trigger, "{}", now);
            store.publish(trigger, ignored -> { }, now);
            store.setEnabled(trigger, true, now);
            RunData run = store.createRun(trigger, now);
            TaskData task = run.getJobs().get(0).getTasks().get(0);
            TaskTransitionResult dispatch = store.applyTaskEvent(
                    TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH, task, "worker", now, null).withScope(original));
            assertEquals(TransitionDisposition.APPLIED, dispatch.getDisposition());
            assertEquals(original.getEpoch(), dispatch.getAttempt().getAuthorizingBucketEpoch());
            TaskEvent event = TaskEvent.local(TaskEvent.Type.DISPATCH_ACK, dispatch.getTask(), "worker", now, null)
                    .withScope(original);
            String before = dev.asteria.common.json.Json.write(store.getRun(run.getId()));
            jdbc.update("UPDATE ast_buckets SET epoch=epoch+1 WHERE id=?", bucketId);
            current.set(new BucketWriteScope(bucketId, "broker", session.getInstanceId(), original.getEpoch() + 1));

            TaskTransitionResult result = store.applyTaskEvent(event);

            assertEquals(TransitionDisposition.REJECTED, result.getDisposition());
            assertEquals("BROKER_FENCED", result.getRejectionCode());
            assertEquals(before, dev.asteria.common.json.Json.write(store.getRun(run.getId())));
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts", Integer.class));

            jdbc.update("UPDATE ast_buckets SET state='RECOVERING' WHERE id=?", bucketId);
            org.junit.jupiter.api.Assertions.assertTrue(store.recoverOwnedBucket(current.get()));
            RunData recovered = store.getRun(run.getId());
            assertEquals(Long.valueOf(current.get().getEpoch()), recovered.getOwnerEpoch());
            assertEquals("UNKNOWN", recovered.getJobs().get(0).getTasks().get(0).getStatus());
            TaskAttempt attempt = new TaskAttemptRepository(source).find(task.getId(), 1).orElseThrow();
            assertEquals(AttemptStatus.UNKNOWN, attempt.getStatus());
            assertEquals(original.getEpoch(), attempt.getAuthorizingBucketEpoch());
            assertEquals(dispatch.getAttempt().getFencingToken(), attempt.getFencingToken());
            assertEquals(dispatch.getAttempt().getLeaseExpireAt(), attempt.getLeaseExpireAt());

            jdbc.update("UPDATE ast_runs SET broker_id='foreign' WHERE id=?", run.getId());
            org.junit.jupiter.api.Assertions.assertFalse(store.recoverOwnedBucket(current.get()));
            assertEquals("foreign", jdbc.queryForObject("SELECT broker_id FROM ast_runs WHERE id=?",
                    String.class, run.getId()));
            jdbc.update("UPDATE ast_runs SET broker_id='broker' WHERE id=?", run.getId());
            String scheduleId = jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=?",
                    String.class, trigger);
            jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id,claim_epoch) "
                            + "VALUES (?,?,?,'CLAIMED',?,?,?)", UUID.randomUUID().toString(), scheduleId,
                    now.toEpochMilli(), now.toEpochMilli(), bucketId, current.get().getEpoch());
            org.junit.jupiter.api.Assertions.assertFalse(store.recoverOwnedBucket(current.get()));
        }
    }

    @Test
    void scheduleOwnerConsumesFirstCompletionFromAnotherBucketOnce() throws Exception {
        JdbcBucketStore buckets = new JdbcBucketStore(source);
        try (BrokerSession session = buckets.openSession("broker", "broker")) {
            JdbcBucketOwnershipRepository ownership = new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(30));
            BucketData grant = ownership.bindInitialOwnership(ownership.getOwnership(1), session).getOwnership();
            BucketWriteScope scope = new BucketWriteScope(1, "broker", session.getInstanceId(), grant.getEpoch());
            BucketData runGrant = ownership.bindInitialOwnership(ownership.getOwnership(2), session).getOwnership();
            BucketWriteScope runScope = new BucketWriteScope(2, "broker", session.getInstanceId(), runGrant.getEpoch());
            AtomicBoolean runAuthorized = new AtomicBoolean(true);
            jdbc.update("UPDATE ast_buckets SET state='ACTIVE' WHERE id IN (1,2)");
            BucketAuthorization authorization = new BucketAuthorization() {
                public Optional<BucketWriteScope> currentScope(int bucketId) {
                    if (bucketId == 1) {
                        return Optional.of(scope);
                    }
                    return bucketId == 2 && runAuthorized.get() ? Optional.of(runScope) : Optional.empty();
                }

                public boolean isCurrent(BucketWriteScope candidate) {
                    return scope.sameGrant(candidate) || runAuthorized.get() && runScope.sameGrant(candidate);
                }
            };
            JdbcTaskStore store = new JdbcTaskStore(source, session, authorization, Duration.ofSeconds(30));
            String trigger = UUID.randomUUID().toString();
            String schedule = UUID.randomUUID().toString();
            String occurrence = UUID.randomUUID().toString();
            long completedAt = Instant.now().toEpochMilli();
            jdbc.update("INSERT INTO ast_triggers(id,name,published_revision,enabled,created_at_ms,updated_at_ms) "
                    + "VALUES (?,'fixed-delay',1,TRUE,?,?)", trigger, completedAt, completedAt);
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) "
                    + "VALUES (?,1,'{}',?)", trigger, completedAt);
            jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,interval_ms,initial_delay_ms,"
                    + "enabled,next_fire_time_ms,bucket_id) VALUES (?,?,1,'FIXED_DELAY','UTC',1000,0,TRUE,NULL,1)",
                    schedule, trigger);
            jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) "
                    + "VALUES (?,?,?,'WAITING',?,2)", occurrence, schedule, completedAt - 5000, completedAt - 5000);
            Instant completed = Instant.ofEpochMilli(completedAt);
            RunData run = store.claimOccurrence(occurrence, completed, null, runScope);
            TaskData task = run.getJobs().get(0).getTasks().get(0);
            TaskTransitionResult dispatch = store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH,
                    task, "worker", completed, null).withScope(runScope));
            assertEquals(TransitionDisposition.APPLIED, dispatch.getDisposition());
            task = dispatch.getTask();
            TaskTransitionResult started = store.applyTaskEvent(TaskEvent.report(TaskEvent.Type.STARTED,
                    task.getId(), task.getJobId(), task.getExecutionId(), task.getCurrentAttemptNo(),
                    task.getLastFencingToken(), "worker", completed, null, null, null, false, null).withScope(runScope));
            assertEquals(TransitionDisposition.APPLIED, started.getDisposition());
            TaskTransitionResult finished = store.applyTaskEvent(TaskEvent.report(TaskEvent.Type.SUCCESS,
                    task.getId(), task.getJobId(), task.getExecutionId(), task.getCurrentAttemptNo(),
                    task.getLastFencingToken(), "worker", completed, "{}", null, null, false, null).withScope(runScope));
            assertEquals(TransitionDisposition.APPLIED, finished.getDisposition());
            assertEquals(Long.valueOf(completedAt), jdbc.queryForObject(
                    "SELECT feedback_completed_at_ms FROM ast_runs WHERE id=?", Long.class, run.getId()));
            jdbc.update("UPDATE ast_runs SET status='READY',finished_at_ms=NULL,broker_id='foreign' WHERE id=?", run.getId());
            runAuthorized.set(false);

            CountDownLatch start = new CountDownLatch(1);
            var executor = Executors.newFixedThreadPool(2);
            try {
                var first = executor.submit(() -> {
                    start.await();
                    return store.consumeScheduleFeedback(10);
                });
                var second = executor.submit(() -> {
                    start.await();
                    return store.consumeScheduleFeedback(10);
                });
                start.countDown();
                assertEquals(1, first.get(10, TimeUnit.SECONDS) + second.get(10, TimeUnit.SECONDS));
            } finally {
                executor.shutdownNow();
            }
            assertEquals(completedAt + 1000, jdbc.queryForObject(
                    "SELECT next_fire_time_ms FROM ast_schedules WHERE id=?", Long.class, schedule));
            assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=?",
                    Integer.class, schedule));
            assertEquals(0, store.consumeScheduleFeedback(10));
        }
    }
}
