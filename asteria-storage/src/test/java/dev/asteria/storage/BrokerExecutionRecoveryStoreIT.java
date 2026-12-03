package dev.asteria.storage;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/** Real ownership transactions; each scenario owns its schema and stable identity locks. */
class BrokerExecutionRecoveryStoreIT {
    @Test
    void normalClaimRecordsItsGrantAndCommitsOneTriggeredRoot() {
        try (Fixture fixture = new Fixture()) {
            String occurrence = fixture.occurrence("WAITING", null);
            fixture.db.jdbc.update("UPDATE ast_occurrences SET fire_time_ms=" + FailoverTestSchema.NOW + "-1 WHERE id=?", occurrence);
            RunData run = fixture.first.store.claimOccurrence(occurrence, Instant.ofEpochMilli(fixture.db.now()), null,
                    fixture.first.scope);
            assertNotNull(run);
            assertEquals(fixture.first.scope.getEpoch(), fixture.db.jdbc.queryForObject(
                    "SELECT claim_epoch FROM ast_occurrences WHERE id=?", Long.class, occurrence));
            assertEquals("TRIGGERED", fixture.db.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
            assertNull(fixture.first.store.claimOccurrence(occurrence, Instant.now(), null, fixture.first.scope));
            assertEquals(1, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=?", Integer.class, occurrence));
        }
    }

    @Test
    void previousEpochClaimWithoutRunIsRequeuedWithoutChangingItsSchedule() {
        try (Fixture fixture = new Fixture()) {
            String occurrence = fixture.occurrence("CLAIMED", fixture.first.scope.getEpoch());
            var before = fixture.db.jdbc.queryForMap("SELECT schedule_id,fire_time_ms,created_at_ms FROM ast_occurrences WHERE id=?", occurrence);
            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertEquals("WAITING", fixture.db.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
            assertNull(fixture.db.jdbc.queryForObject("SELECT claim_epoch FROM ast_occurrences WHERE id=?", Long.class, occurrence));
            assertEquals(before, fixture.db.jdbc.queryForMap("SELECT schedule_id,fire_time_ms,created_at_ms FROM ast_occurrences WHERE id=?", occurrence));
            assertEquals(0, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs", Integer.class));
        }
    }

    @Test
    void committedRunIsConfirmedInsteadOfRecreatedForWaitingOrClaimedOccurrence() {
        for (String state : List.of("WAITING", "CLAIMED")) {
            try (Fixture fixture = new Fixture()) {
                String occurrence = fixture.occurrence(state, "CLAIMED".equals(state) ? fixture.first.scope.getEpoch() : null);
                RunData original = fixture.run(null);
                fixture.db.jdbc.update("UPDATE ast_runs SET occurrence_id=? WHERE id=?", occurrence, original.getId());
                Owner next = fixture.takeover("p4m4-b");
                assertTrue(next.store.recoverOwnedBucket(next.scope));
                assertEquals("TRIGGERED", fixture.db.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
                assertEquals(original.getId(), fixture.db.jdbc.queryForObject("SELECT id FROM ast_runs WHERE occurrence_id=?", String.class, occurrence));
                assertEquals(1, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs", Integer.class));
                assertEquals(task(original).getExecutionId(), task(next.store.getRun(original.getId())).getExecutionId());
            }
        }
    }

    @Test
    void newOwnerAdoptsReadyRunWithoutRecreatingLogicalWork() {
        try (Fixture fixture = new Fixture()) {
            RunData original = fixture.run(null);
            TaskData task = task(original);
            Owner next = fixture.takeover("p4m4-b");

            assertTrue(next.store.recoverOwnedBucket(next.scope), "Foreign READY Run must be accepted");
            RunData recovered = next.store.getRun(original.getId());
            assertEquals("p4m4-b", recovered.getBrokerId());
            assertEquals(next.scope.getEpoch(), recovered.getOwnerEpoch());
            assertEquals(task.getId(), task(recovered).getId());
            assertEquals(task.getExecutionId(), task(recovered).getExecutionId());
            assertEquals("READY", task(recovered).getStatus());
            assertEquals(0, task(recovered).getCurrentAttemptNo());
            assertEquals(1, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs", Integer.class));
            assertEquals(1, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks", Integer.class));
            assertEquals(0, fixture.attempts().listByTask(task.getId()).size());
        }
    }

    @Test
    void unexpiredPhysicalAttemptBecomesUnknownAndTrustedResultCanConverge() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            TaskAttempt original = fixture.attempts().find(running.getId(), 1).orElseThrow();
            Owner next = fixture.takeover("p4m4-b");

            assertTrue(next.store.recoverOwnedBucket(next.scope));
            TaskData uncertain = task(next.store.getRun(run.getId()));
            TaskAttempt preserved = fixture.attempts().find(running.getId(), 1).orElseThrow();
            assertEquals("UNKNOWN", uncertain.getStatus());
            assertEquals(AttemptStatus.UNKNOWN, preserved.getStatus());
            assertEquals(original.getFencingToken(), preserved.getFencingToken());
            assertEquals(original.getLeaseExpireAt(), preserved.getLeaseExpireAt());
            assertEquals(original.getAuthorizingBucketEpoch(), preserved.getAuthorizingBucketEpoch());
            assertEquals(original.getStartedTime(), preserved.getStartedTime());
            assertEquals(0, uncertain.getRetryCount());
            assertTrue(next.store.expiredAttempts(10).isEmpty(), "A valid old execution lease is not LOST");

            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            TaskEvent success = report(TaskEvent.Type.SUCCESS, uncertain, "{\"value\":1}").withScope(next.scope);
            assertTrue(next.store.applyTaskEvent(success).isApplied());
            RunData completed = next.store.getRun(run.getId());
            assertEquals("SUCCESS", completed.getStatus());
            long version = task(completed).getVersion();
            assertEquals(TransitionDisposition.DUPLICATE, next.store.applyTaskEvent(success).getDisposition());
            assertEquals(version, task(next.store.getRun(run.getId())).getVersion());
            assertEquals(1, fixture.attempts().listByTask(running.getId()).size());
        }
    }

    @Test
    void expiredAdoptedAttemptUsesOriginalBudgetAndCreatesOneNewIdentityGeneration() {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            fixture.db.jdbc.update("UPDATE ast_task_attempts SET lease_expire_at_ms="
                    + FailoverTestSchema.NOW + "-1 WHERE task_id=?", running.getId());
            List<RecoveryCandidate> candidates = next.store.expiredAttempts(10);
            assertEquals(1, candidates.size());
            assertTrue(next.store.applyTaskEvent(candidates.get(0).getEvent()).isApplied());
            assertFalse(next.store.applyTaskEvent(candidates.get(0).getEvent()).isApplied());
            TaskData retry = task(next.store.getRun(run.getId()));
            assertEquals("RETRY_WAIT", retry.getStatus());
            assertEquals(1, retry.getRetryCount());
            assertEquals(running.getExecutionId(), retry.getExecutionId());
            TaskAttempt lost = fixture.attempts().find(running.getId(), 1).orElseThrow();
            assertEquals(AttemptStatus.LOST, lost.getStatus());
            TaskTransitionResult allocated = next.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.PREPARE_RETRY,
                    retry, "replacement", retry.getNextRetryAt(), null).withScope(next.scope));
            assertTrue(allocated.isApplied());
            assertEquals(2, allocated.getAttempt().getAttemptNo());
            assertEquals(next.scope.getEpoch(), allocated.getAttempt().getAuthorizingBucketEpoch());
            assertEquals(running.getExecutionId(), allocated.getTask().getExecutionId());
            assertTrue(allocated.getAttempt().getFencingToken() > lost.getFencingToken());
            assertEquals("STALE_ATTEMPT", next.store.applyTaskEvent(
                    report(TaskEvent.Type.SUCCESS, running, "null").withScope(next.scope)).getRejectionCode());
            assertEquals(AttemptStatus.LOST, fixture.attempts().find(running.getId(), 1).orElseThrow().getStatus());
        }
    }

    @Test
    void secondTakeoverContinuesCommittedBroadcastBatchesWithoutRepeatingSuccess() {
        try (Fixture fixture = new Fixture()) {
            List<String> targets = java.util.stream.IntStream.range(0, 18).mapToObj(i -> "worker-" + i).toList();
            RunData run = fixture.run(targets);
            List<TaskData> tasks = run.getJobs().get(0).getTasks();
            for (TaskData task : tasks) {
                fixture.start(fixture.first, task, task.getTargetWorkerId());
            }
            TaskData successful = task(fixture.first.store.getRun(run.getId()));
            assertTrue(fixture.first.store.applyTaskEvent(report(TaskEvent.Type.SUCCESS, successful, "null")
                    .withScope(fixture.first.scope)).isApplied());
            TaskAttempt terminal = fixture.attempts().find(successful.getId(), 1).orElseThrow();
            Owner second = fixture.takeover("p4m4-b");
            assertFalse(second.store.recoverOwnedBucket(second.scope), "17 active Tasks require two batches");
            assertEquals(16, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_tasks WHERE status='UNKNOWN'", Integer.class));
            Owner third = fixture.takeover("p4m4-c");
            assertTrue(third.store.recoverOwnedBucket(third.scope));
            RunData accepted = third.store.getRun(run.getId());
            assertEquals("p4m4-c", accepted.getBrokerId());
            assertEquals(18, accepted.getJobs().get(0).getTasks().size());
            assertEquals(17, accepted.getJobs().get(0).getTasks().stream().filter(t -> "UNKNOWN".equals(t.getStatus())).count());
            TaskAttempt unchanged = fixture.attempts().find(successful.getId(), 1).orElseThrow();
            assertEquals(terminal.getStatus(), unchanged.getStatus());
            assertEquals(terminal.getFinishedTime(), unchanged.getFinishedTime());
            assertEquals(terminal.getAuthorizingBucketEpoch(), unchanged.getAuthorizingBucketEpoch());
            assertEquals(18, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts", Integer.class));
        }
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
        private final FailoverTestSchema db = new FailoverTestSchema("19");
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
