package dev.asteria.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Adversarial real-MySQL tests of execution adoption and captured authorization. */
class BrokerExecutionRecoveryFencingIT {
    @Test
    void inconsistentParentPathStillFencesEarlierOccurrenceRepairsBeforeCommit() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            fixture.db.jdbc.update("UPDATE ast_runs SET status='SUCCESS' WHERE id=?", run.getId());
            String occurrence = fixture.occurrence("CLAIMED", fixture.first.scope.getEpoch());
            Owner next = fixture.takeover("p4m4-b");
            Map<String, Object> before = fixture.db.jdbc.queryForMap("SELECT * FROM ast_occurrences WHERE id=?", occurrence);
            long lease = fixture.ownership.getOwnership(next.scope.getBucketId()).getLeaseExpireAt().toEpochMilli();
            fixture.db.jdbc.execute("CREATE TRIGGER expire_recovery_scope BEFORE UPDATE ON ast_occurrences "
                    + "FOR EACH ROW UPDATE ast_buckets SET lease_expire_at_ms=0 WHERE id=" + next.scope.getBucketId());

            assertThrows(BrokerFencedException.class, () -> next.store.recoverOwnedBucket(next.scope));

            assertEquals(before, fixture.db.jdbc.queryForMap("SELECT * FROM ast_occurrences WHERE id=?", occurrence));
            assertEquals(lease, fixture.ownership.getOwnership(next.scope.getBucketId()).getLeaseExpireAt().toEpochMilli());
        }
    }

    @ParameterizedTest
    @CsvSource({"READY,SUCCESS", "READY,DEAD", "SUCCESS,SUCCESS", "FAILED,DEAD"})
    void unsettledParentsWithOnlyTerminalChildrenCannotBeCertifiedRecovered(String jobState, String taskState) {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData task = task(run);
            fixture.db.jdbc.update("UPDATE ast_tasks SET status=?,finished_at_ms=? WHERE id=?",
                    taskState, fixture.db.now(), task.getId());
            fixture.db.jdbc.update("UPDATE ast_jobs SET status=? WHERE id=?", jobState, task.getJobId());
            Map<String, Object> beforeRun = fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId());
            Map<String, Object> beforeJob = fixture.db.jdbc.queryForMap("SELECT * FROM ast_jobs WHERE id=?", task.getJobId());
            Map<String, Object> beforeTask = fixture.db.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", task.getId());
            Owner next = fixture.takeover("p4m4-b");

            assertRecoveryBlocked(next);

            assertEquals(beforeRun, fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId()));
            assertEquals(beforeJob, fixture.db.jdbc.queryForMap("SELECT * FROM ast_jobs WHERE id=?", task.getJobId()));
            assertEquals(beforeTask, fixture.db.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", task.getId()));
            assertTrue(fixture.attempts().listByTask(task.getId()).isEmpty());
        }
    }

    @Test
    void currentOwnerCannotRenewAnOldEpochAttemptEvenIfItsStateStillLooksRunning() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            forceActiveState(fixture, running, "RUNNING");
            Map<String, Object> before = fixture.db.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id=?", running.getId());

            LeaseRenewal request = new LeaseRenewal(running.getId(), running.getJobId(), running.getExecutionId(),
                    1, running.getWorkerId(), running.getLastFencingToken(), 1);
            assertEquals("BROKER_FENCED", next.store.renewLease(request, next.scope).getRejectionCode());
            assertEquals(before, fixture.db.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id=?", running.getId()));
        }
    }

    @Test
    void currentOwnerCannotAcceptStartedForAnOldEpochDispatchWithAnUnexpiredToken() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            forceActiveState(fixture, running, "DISPATCHING");
            TaskData snapshot = task(next.store.getRun(run.getId()));

            TaskTransitionResult result = next.store.applyTaskEvent(report(TaskEvent.Type.STARTED, snapshot, null).withScope(next.scope));
            assertEquals("BROKER_FENCED", result.getRejectionCode());
            assertEquals("DISPATCHING", task(next.store.getRun(run.getId())).getStatus());
            assertEquals(snapshot.getVersion(), task(next.store.getRun(run.getId())).getVersion());
        }
    }

    @Test
    void currentOwnerCannotAcknowledgeAnOldEpochDispatchWithAnUnexpiredToken() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            forceActiveState(fixture, running, "DISPATCHING");
            TaskData snapshot = task(next.store.getRun(run.getId()));

            TaskTransitionResult result = next.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DISPATCH_ACK,
                    snapshot, snapshot.getWorkerId(), Instant.now(), null).withScope(next.scope));
            assertEquals("BROKER_FENCED", result.getRejectionCode());
            assertEquals("DISPATCHING", task(next.store.getRun(run.getId())).getStatus());
            assertEquals(snapshot.getVersion(), task(next.store.getRun(run.getId())).getVersion());
        }
    }

    @Test
    void adoptedCancellationKeepsAllExecutionEvidenceAndOnlyConfirmedStopCanFinishIt() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            LeaseRenewal renewal = new LeaseRenewal(running.getId(), running.getJobId(), running.getExecutionId(),
                    1, running.getWorkerId(), running.getLastFencingToken(), 1);
            assertEquals(TransitionDisposition.APPLIED, fixture.first.store.renewLease(renewal, fixture.first.scope).getDisposition());
            fixture.db.jdbc.update("UPDATE ast_tasks SET timeout_at_ms=" + FailoverTestSchema.NOW + "-1 WHERE id=?", running.getId());
            TaskData expired = task(fixture.first.store.getRun(run.getId()));
            assertTrue(fixture.first.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.REQUEST_TIMEOUT,
                    expired, expired.getWorkerId(), Instant.now(), null).withScope(fixture.first.scope)).isApplied());
            TaskAttempt original = fixture.attempts().find(running.getId(), 1).orElseThrow();
            TaskData cancelled = task(fixture.first.store.getRun(run.getId()));
            Owner next = fixture.takeover("p4m4-b");

            assertTrue(next.store.recoverOwnedBucket(next.scope));
            TaskData unknown = task(next.store.getRun(run.getId()));
            TaskAttempt adopted = fixture.attempts().find(running.getId(), 1).orElseThrow();
            assertEquals("UNKNOWN", unknown.getStatus());
            assertEquals(AttemptStatus.UNKNOWN, adopted.getStatus());
            assertEquals(cancelled.getCancelRequestedAt(), unknown.getCancelRequestedAt());
            assertEquals(original.getCancelRequestedAt(), adopted.getCancelRequestedAt());
            assertEquals(original.getStartedTime(), adopted.getStartedTime());
            assertEquals(original.getDispatchedTime(), adopted.getDispatchedTime());
            assertEquals(original.getFencingToken(), adopted.getFencingToken());
            assertEquals(original.getLeaseExpireAt(), adopted.getLeaseExpireAt());
            assertEquals(1, adopted.getLeaseRenewSeq());
            assertEquals(original.getAuthorizingBucketEpoch(), adopted.getAuthorizingBucketEpoch());
            assertEquals(cancelled.getTimeoutAt(), unknown.getTimeoutAt());
            assertEquals(cancelled.getRetryCount(), unknown.getRetryCount());
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            assertFalse(next.store.applyTaskEvent(report(TaskEvent.Type.SUCCESS, unknown, "null").withScope(next.scope)).isApplied());
            assertEquals(unknown.getVersion(), task(next.store.getRun(run.getId())).getVersion());

            TaskEvent stopped = TaskEvent.report(TaskEvent.Type.STOPPED, unknown.getId(), unknown.getJobId(),
                    unknown.getExecutionId(), 1, unknown.getLastFencingToken(), unknown.getWorkerId(),
                    Instant.now(), null, null, null, true, "TIMEOUT").withScope(next.scope);
            assertTrue(next.store.applyTaskEvent(stopped).isApplied());
            assertEquals(AttemptStatus.TIMED_OUT, fixture.attempts().find(running.getId(), 1).orElseThrow().getStatus());
            assertEquals("DEAD", task(next.store.getRun(run.getId())).getStatus());
            assertEquals(1, fixture.attempts().listByTask(running.getId()).size());
        }
    }

    @Test
    void adoptedFailureNeedsActualExitAndRetainsTheOriginalAutomaticRetryBudget() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            TaskData unknown = task(next.store.getRun(run.getId()));
            TaskEvent noExit = TaskEvent.report(TaskEvent.Type.FAILED, unknown.getId(), unknown.getJobId(),
                    unknown.getExecutionId(), 1, unknown.getLastFencingToken(), unknown.getWorkerId(),
                    Instant.now(), null, "failed", null, false, null).withScope(next.scope);
            assertFalse(next.store.applyTaskEvent(noExit).isApplied());
            assertEquals(unknown.getVersion(), task(next.store.getRun(run.getId())).getVersion());
            TaskEvent unsolicitedStop = TaskEvent.report(TaskEvent.Type.STOPPED, unknown.getId(), unknown.getJobId(),
                    unknown.getExecutionId(), 1, unknown.getLastFencingToken(), unknown.getWorkerId(),
                    Instant.now(), null, null, null, true, "TIMEOUT").withScope(next.scope);
            assertFalse(next.store.applyTaskEvent(unsolicitedStop).isApplied());
            assertEquals(unknown.getVersion(), task(next.store.getRun(run.getId())).getVersion());

            assertTrue(next.store.applyTaskEvent(report(TaskEvent.Type.FAILED, unknown, null).withScope(next.scope)).isApplied());
            TaskData retry = task(next.store.getRun(run.getId()));
            assertEquals("RETRY_WAIT", retry.getStatus());
            assertEquals(1, retry.getRetryCount());
            assertEquals(running.getExecutionId(), retry.getExecutionId());
            assertEquals(AttemptStatus.FAILED, fixture.attempts().find(running.getId(), 1).orElseThrow().getStatus());
            assertEquals(1, fixture.attempts().listByTask(running.getId()).size());
        }
    }

    @ParameterizedTest
    @CsvSource({"WAITING,1", "WAITING,2", "CLAIMED,1", "CLAIMED,2"})
    void currentOrFutureClaimProvenanceCannotBeResetOrConfirmedByRecovery(String state, int offset) {
        try (Fixture fixture = new Fixture()) {
            String occurrence = fixture.occurrence(state, fixture.first.scope.getEpoch() + offset);
            Owner next = fixture.takeover("p4m4-b");
            Map<String, Object> before = fixture.db.jdbc.queryForMap("SELECT * FROM ast_occurrences WHERE id=?", occurrence);
            assertRecoveryBlocked(next);
            assertEquals(before, fixture.db.jdbc.queryForMap("SELECT * FROM ast_occurrences WHERE id=?", occurrence));
            assertEquals("RECOVERING", fixture.ownership.getOwnership(next.scope.getBucketId()).getState());
            assertEquals(0, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs", Integer.class));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"revision", "bucket"})
    void occurrenceWithCommittedRunMustMatchItsPublishedRevisionAndBucket(String mismatch) {
        try (Fixture fixture = new Fixture()) {
            String occurrence = fixture.occurrence("CLAIMED", fixture.first.scope.getEpoch());
            RunData run = fixture.run(null);
            fixture.db.jdbc.update("UPDATE ast_runs SET occurrence_id=? WHERE id=?", occurrence, run.getId());
            if ("revision".equals(mismatch)) {
                fixture.db.jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) "
                        + "VALUES(?,2,'{}',?)", fixture.triggerId, fixture.db.now());
                fixture.db.jdbc.update("UPDATE ast_runs SET revision=2 WHERE id=?", run.getId());
            } else {
                fixture.db.jdbc.update("UPDATE ast_runs SET bucket_id=? WHERE id=?",
                        (fixture.first.scope.getBucketId() + 1) % 64, run.getId());
            }
            Map<String, Object> original = fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId());
            Owner next = fixture.takeover("p4m4-b");
            assertRecoveryBlocked(next);
            assertEquals("CLAIMED", fixture.db.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
            assertEquals(original, fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId()));
            assertEquals(1, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs", Integer.class));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"source", "future-source", "lease", "state", "token", "worker"})
    void malformedRuntimeExecutionCannotBeAdoptedOrActivated(String damage) {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            if ("source".equals(damage)) {
                fixture.db.jdbc.update("UPDATE ast_task_attempts SET authorizing_bucket_epoch=NULL WHERE task_id=?", running.getId());
            } else if ("future-source".equals(damage)) {
                fixture.db.jdbc.update("UPDATE ast_task_attempts SET authorizing_bucket_epoch=? WHERE task_id=?",
                        fixture.first.scope.getEpoch() + 2, running.getId());
            } else if ("lease".equals(damage)) {
                fixture.db.jdbc.update("UPDATE ast_task_attempts SET fencing_token=NULL,lease_expire_at_ms=NULL WHERE task_id=?", running.getId());
            } else if ("token".equals(damage)) {
                fixture.db.jdbc.update("UPDATE ast_tasks SET last_fencing_token=last_fencing_token+1 WHERE id=?", running.getId());
            } else if ("worker".equals(damage)) {
                fixture.db.jdbc.update("UPDATE ast_tasks SET worker_id='other-worker' WHERE id=?", running.getId());
            } else {
                fixture.db.jdbc.update("UPDATE ast_task_attempts SET status='DISPATCHED' WHERE task_id=?", running.getId());
            }
            Map<String, Object> beforeRun = fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId());
            Map<String, Object> beforeTask = fixture.db.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", running.getId());
            Map<String, Object> beforeAttempt = fixture.db.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id=?", running.getId());
            Owner next = fixture.takeover("p4m4-b");
            assertRecoveryBlocked(next);
            assertEquals(beforeRun, fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId()));
            assertEquals(beforeTask, fixture.db.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", running.getId()));
            assertEquals(beforeAttempt, fixture.db.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id=?", running.getId()));
        }
    }

    @Test
    void taskWriteFailureRollsBackRunOwnershipAndAllExecutionMetadata() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            Owner next = fixture.takeover("p4m4-b");
            Map<String, Object> beforeRun = fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId());
            Map<String, Object> beforeTask = fixture.db.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", running.getId());
            Map<String, Object> beforeAttempt = fixture.db.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id=?", running.getId());
            fixture.db.jdbc.execute("CREATE TRIGGER fail_adoption_task BEFORE UPDATE ON ast_tasks FOR EACH ROW "
                    + "BEGIN IF NEW.status='UNKNOWN' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected task failure'; END IF; END");

            assertThrows(RuntimeException.class, () -> next.store.recoverOwnedBucket(next.scope));
            assertEquals(beforeRun, fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId()));
            assertEquals(beforeTask, fixture.db.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", running.getId()));
            assertEquals(beforeAttempt, fixture.db.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id=?", running.getId()));
            fixture.db.jdbc.execute("DROP TRIGGER fail_adoption_task");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertEquals(running.getVersion() + 1, task(next.store.getRun(run.getId())).getVersion());
        }
    }

    @Test
    void runWriteFailureRollsBackEarlierOccurrenceRepairInTheSameBucketTransaction() {
        try (Fixture fixture = new Fixture()) {
            String occurrence = fixture.occurrence("CLAIMED", fixture.first.scope.getEpoch());
            RunData run = fixture.run(null);
            Owner next = fixture.takeover("p4m4-b");
            Map<String, Object> before = fixture.db.jdbc.queryForMap("SELECT * FROM ast_occurrences WHERE id=?", occurrence);
            Map<String, Object> beforeRun = fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId());
            fixture.db.jdbc.execute("CREATE TRIGGER fail_adoption_run BEFORE UPDATE ON ast_runs FOR EACH ROW "
                    + "BEGIN IF NEW.broker_id='p4m4-b' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected run failure'; END IF; END");

            assertThrows(RuntimeException.class, () -> next.store.recoverOwnedBucket(next.scope));
            assertEquals(before, fixture.db.jdbc.queryForMap("SELECT * FROM ast_occurrences WHERE id=?", occurrence));
            assertEquals(beforeRun, fixture.db.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run.getId()));
            fixture.db.jdbc.execute("DROP TRIGGER fail_adoption_run");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertEquals("WAITING", fixture.db.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
            assertNull(fixture.db.jdbc.queryForObject("SELECT claim_epoch FROM ast_occurrences WHERE id=?", Long.class, occurrence));
        }
    }

    @Test
    void concurrentIndependentRecoveryTransactionsChangeEachTaskVersionOnlyOnce() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            Owner next = fixture.takeover("p4m4-b");
            BucketData ownership = fixture.ownership.getOwnership(next.scope.getBucketId());
            Owner sameGrant = new Owner(fixture, next.session, ownership);
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch release = new CountDownLatch(1);
            var executor = Executors.newFixedThreadPool(2);
            try {
                var first = executor.submit(() -> {
                    ready.countDown();
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    return next.store.recoverOwnedBucket(next.scope);
                });
                var second = executor.submit(() -> {
                    ready.countDown();
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    return sameGrant.store.recoverOwnedBucket(sameGrant.scope);
                });
                assertTrue(ready.await(10, TimeUnit.SECONDS));
                release.countDown();
                assertTrue(first.get(20, TimeUnit.SECONDS));
                assertTrue(second.get(20, TimeUnit.SECONDS));
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
            RunData recovered = next.store.getRun(run.getId());
            assertEquals(next.scope.getEpoch(), recovered.getOwnerEpoch());
            assertEquals("p4m4-b", recovered.getBrokerId());
            assertEquals("UNKNOWN", task(recovered).getStatus());
            assertEquals(running.getVersion() + 1, task(recovered).getVersion());
            assertEquals(running.getExecutionId(), task(recovered).getExecutionId());
            assertEquals(1, fixture.attempts().listByTask(running.getId()).size());
            assertThrows(BrokerFencedException.class, () -> fixture.first.store.recoverOwnedBucket(fixture.first.scope));
            assertEquals(running.getVersion() + 1, task(next.store.getRun(run.getId())).getVersion());
        }
    }

    private static void assertRecoveryBlocked(Owner owner) {
        boolean completed = false;
        try {
            completed = owner.store.recoverOwnedBucket(owner.scope);
        } catch (RuntimeException rejected) {
            // A failed validation may abort the transaction; it must never certify completion.
        }
        assertFalse(completed, "Unproven runtime state must not certify safe Bucket activation");
    }

    @Test
    void anInvalidBucketDoesNotPreventTheSameBrokerFromRecoveringAnotherBucket() {
        try (Fixture fixture = new Fixture()) {
            String otherTrigger;
            do {
                otherTrigger = fixture.first.store.createTrigger("independent-bucket", Instant.now());
            } while (fixture.buckets.bucketFor(otherTrigger) == fixture.first.scope.getBucketId());
            int otherBucketId = fixture.buckets.bucketFor(otherTrigger);
            BucketOwnershipResult initial = fixture.ownership.bindInitialOwnership(
                    fixture.ownership.getOwnership(otherBucketId), fixture.first.session);
            assertTrue(initial.isApplied(), initial.getReason());
            Owner otherOriginal = new Owner(fixture, fixture.first.session, initial.getOwnership());
            assertTrue(fixture.ownership.activate(otherOriginal.scope, otherOriginal.session).isApplied());
            otherOriginal.store.saveDraft(otherTrigger, "{}", Instant.now());
            otherOriginal.store.publish(otherTrigger, ignored -> { }, Instant.now());
            otherOriginal.store.setEnabled(otherTrigger, true, Instant.now());
            RunData run = otherOriginal.store.createRun(otherTrigger, Instant.now());
            fixture.occurrence("CLAIMED", fixture.first.scope.getEpoch() + 1);
            Owner next = fixture.takeover("p4m4-b");
            fixture.db.expire(otherBucketId);
            BucketOwnershipResult takeover = fixture.ownership.tryFailover(
                    fixture.ownership.getOwnership(otherBucketId), next.session);
            assertTrue(takeover.isApplied(), takeover.getReason());
            Owner otherNext = new Owner(fixture, next.session, takeover.getOwnership());

            assertRecoveryBlocked(next);
            assertTrue(otherNext.store.recoverOwnedBucket(otherNext.scope));
            assertTrue(fixture.ownership.activate(otherNext.scope, otherNext.session).isApplied());
            assertEquals("RECOVERING", fixture.ownership.getOwnership(next.scope.getBucketId()).getState());
            assertEquals("ACTIVE", fixture.ownership.getOwnership(otherBucketId).getState());
            assertEquals("p4m4-b", otherNext.store.getRun(run.getId()).getBrokerId());
            assertEquals(otherNext.scope.getEpoch(), otherNext.store.getRun(run.getId()).getOwnerEpoch());
            assertEquals("READY", task(otherNext.store.getRun(run.getId())).getStatus());
        }
    }

    private static void forceActiveState(Fixture fixture, TaskData task, String state) {
        fixture.db.jdbc.update("UPDATE ast_tasks SET status=? WHERE id=?", state, task.getId());
        fixture.db.jdbc.update("UPDATE ast_task_attempts SET status=? WHERE task_id=?", state, task.getId());
    }

    private static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private static TaskEvent report(TaskEvent.Type type, TaskData task, String result) {
        return TaskEvent.report(type, task.getId(), task.getJobId(), task.getExecutionId(), task.getCurrentAttemptNo(),
                task.getLastFencingToken(), task.getWorkerId(), Instant.now(), result, null, null, true, null);
    }

    private static final class Owner {
        private final BrokerSession session;
        private final BucketWriteScope scope;
        private final JdbcTaskStore store;

        private Owner(Fixture fixture, BrokerSession session, BucketData bucket) {
            this.session = session;
            scope = new BucketWriteScope(bucket.getId(), session.getBrokerId(), session.getInstanceId(), bucket.getEpoch());
            BucketAuthorization authorization = new BucketAuthorization() {
                public Optional<BucketWriteScope> currentScope(int bucketId) {
                    return bucketId == scope.getBucketId() ? Optional.of(scope) : Optional.empty();
                }

                public boolean isCurrent(BucketWriteScope candidate) {
                    return candidate != null && scope.sameGrant(candidate);
                }
            };
            store = new JdbcTaskStore(fixture.db.source, session, authorization, Duration.ofMinutes(2));
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final FailoverTestSchema db = new FailoverTestSchema("21");
        private final JdbcBucketStore buckets = new JdbcBucketStore(db.source);
        private final JdbcBucketOwnershipRepository ownership = new JdbcBucketOwnershipRepository(db.source, Duration.ofMinutes(2));
        private final List<BrokerSession> sessions = new ArrayList<>();
        private final Owner first;
        private final String triggerId;

        private Fixture() {
            buckets.initialize(64, List.of("p4m4-a"));
            BrokerSession session = open("p4m4-a");
            JdbcTaskStore definitions = new JdbcTaskStore(db.source, session, new BucketAuthorization() {
                public Optional<BucketWriteScope> currentScope(int id) { return Optional.empty(); }
                public boolean isCurrent(BucketWriteScope scope) { return false; }
            }, Duration.ofMinutes(2));
            triggerId = definitions.createTrigger("recovery", Instant.now());
            BucketData grant = ownership.bindInitialOwnership(ownership.getOwnership(buckets.bucketFor(triggerId)), session).getOwnership();
            first = new Owner(this, session, grant);
            assertTrue(ownership.activate(first.scope, session).isApplied());
            first.store.saveDraft(triggerId, "{\"retry\":{\"maxRetry\":2,\"retryIntervalMillis\":0}}", Instant.now());
            first.store.publish(triggerId, ignored -> { }, Instant.now());
            first.store.setEnabled(triggerId, true, Instant.now());
        }

        private BrokerSession open(String id) {
            BrokerSession session = buckets.openSession(id, "http://" + id);
            sessions.add(session);
            buckets.setFailoverReady(session, true);
            return session;
        }

        private RunData run(List<String> targets) {
            return first.store.createRun(triggerId, Instant.now(), ignored -> targets);
        }

        private String occurrence(String status, Long epoch) {
            String id;
            do {
                id = java.util.UUID.randomUUID().toString();
            } while (buckets.bucketFor(id) != first.scope.getBucketId());
            String schedule = db.jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=? AND revision=1", String.class, triggerId);
            db.jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id,claim_epoch) "
                            + "VALUES(?,?,?,?,?,?,?)", id, schedule, db.now() + 60000, status, db.now(), first.scope.getBucketId(), epoch);
            return id;
        }

        private Owner takeover(String id) {
            BrokerSession session = open(id);
            db.expire(first.scope.getBucketId());
            BucketOwnershipResult claimed = ownership.tryFailover(ownership.getOwnership(first.scope.getBucketId()), session);
            assertTrue(claimed.isApplied(), claimed.getReason());
            return new Owner(this, session, claimed.getOwnership());
        }

        private TaskData start(Owner owner, TaskData task, String worker) {
            TaskTransitionResult assigned = owner.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH,
                    task, worker, Instant.now(), null).withScope(owner.scope));
            assertTrue(assigned.isApplied());
            TaskTransitionResult started = owner.store.applyTaskEvent(report(TaskEvent.Type.STARTED, assigned.getTask(), null)
                    .withScope(owner.scope));
            assertTrue(started.isApplied());
            return started.getTask();
        }

        private TaskAttemptRepository attempts() {
            return new TaskAttemptRepository(db.source);
        }

        @Override
        public void close() {
            try {
                for (int i = sessions.size() - 1; i >= 0; i--) {
                    sessions.get(i).close();
                }
            } finally {
                db.close();
            }
        }
    }
}
