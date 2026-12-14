package dev.asteria.storage;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Real ownership transactions; each scenario owns its schema and stable identity locks. */
class BrokerExecutionRecoveryStoreIT {
    @Test
    void queueRejectionCommitsOnceAndFailoverPreservesTheDelayBudget() throws Exception {
        try (Fixture fixture = new Fixture(1)) {
            RunData run = fixture.run(null);
            TaskData assigned = fixture.allocate(fixture.first, task(run), "worker");
            TaskEvent refusal = TaskEvent.workerCapacityRejected(assigned, Duration.ofMillis(250));
            assertEquals(1, race(fixture.first, refusal, refusal));
            RunData waiting = fixture.first.store.getRun(run.getId());
            TaskData delayed = task(waiting);
            assertEquals("READY", waiting.getStatus());
            assertEquals("READY", waiting.getJobs().get(0).getStatus());
            assertEquals("DELAYED", delayed.getStatus());
            assertEquals(1, delayed.getDelayCount());
            assertEquals(0, delayed.getRetryCount());
            assertEquals(1, fixture.first.store.delayedTaskCount());
            TaskAttempt original = fixture.attempts().find(assigned.getId(), 1).orElseThrow();
            assertEquals("REJECTED_BEFORE_START", original.getErrorCode());
            assertNull(original.getStartedTime());
            assertEquals(assigned.getLastFencingToken(), original.getFencingToken());

            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            assertEquals("BROKER_FENCED",
                    next.store.applyTaskEvent(refusal.withScope(fixture.first.scope)).getRejectionCode());
            makeDue(fixture, delayed);
            TaskData due = task(next.store.getRun(run.getId()));
            TaskTransitionResult released = next.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DELAY_DUE,
                    due, null, Instant.EPOCH, null).withScope(next.scope));
            assertTrue(released.isApplied());
            assertEquals(0, next.store.delayedTaskCount());
            TaskData assignedAgain = fixture.allocate(next, released.getTask(), "worker");
            TaskTransitionResult terminal = next.store.applyTaskEvent(
                    TaskEvent.workerCapacityRejected(assignedAgain, Duration.ofMillis(250)).withScope(next.scope));
            assertTrue(terminal.isApplied());
            assertEquals("DEAD", terminal.getTask().getStatus());
            assertEquals(RejectionReason.CAPACITY_DELAY_LIMIT_EXHAUSTED, terminal.getTask().getRejectionReason());
            assertEquals(assigned.getExecutionId(), terminal.getTask().getExecutionId());
            assertEquals(0, terminal.getTask().getRetryCount());
            assertEquals(1, terminal.getTask().getDelayCount());
            assertEquals(2, terminal.getAttempt().getAttemptNo());
            assertEquals(original.getErrorCode(), fixture.attempts().find(assigned.getId(), 1).orElseThrow().getErrorCode());
        }
    }

    @Test
    void queueRejectionCompetesWithStartAndRollsBackIfAggregationFails() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData assigned = fixture.allocate(fixture.first, task(run), "worker");
            TaskEvent refusal = TaskEvent.workerCapacityRejected(assigned, Duration.ofMillis(250));
            fixture.db.jdbc.execute("""
                    CREATE TRIGGER worker_capacity_abort BEFORE UPDATE ON ast_jobs FOR EACH ROW
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test failure after writing the Attempt and slot'
                    """);
            try {
                assertThrows(org.springframework.dao.DataAccessException.class,
                        () -> fixture.first.store.applyTaskEvent(refusal.withScope(fixture.first.scope)));
                assertEquals("DISPATCHING", task(fixture.first.store.getRun(run.getId())).getStatus());
                assertEquals(AttemptStatus.DISPATCHING,
                        fixture.attempts().find(assigned.getId(), 1).orElseThrow().getStatus());
                assertEquals(0, fixture.first.store.delayedTaskCount());
            } finally {
                fixture.db.jdbc.execute("DROP TRIGGER worker_capacity_abort");
            }
            assertEquals(1, race(fixture.first, refusal, report(TaskEvent.Type.STARTED, assigned, null)));
            TaskData settled = task(fixture.first.store.getRun(run.getId()));
            assertTrue(List.of("DELAYED", "RUNNING").contains(settled.getStatus()));
            assertEquals(0, settled.getRetryCount());
            assertEquals("DELAYED".equals(settled.getStatus()) ? 1 : 0, fixture.first.store.delayedTaskCount());
        }
    }

    @Test
    void concurrentAdmissionsUseOneSlotAndTheOtherTaskEndsWithoutAnAttempt() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.buckets.initializeForSession(64, List.of("p4m4-a"), fixture.first.session, 64);
            RunData firstRun = fixture.run(null);
            RunData secondRun = fixture.run(null);
            TaskData first = task(firstRun);
            TaskData second = task(secondRun);
            assertEquals(2, race(fixture.first,
                    TaskEvent.capacityDelay(first, DelayReason.TEMPORARILY_OVERLOADED, Duration.ofSeconds(30)),
                    TaskEvent.capacityDelay(second, DelayReason.TEMPORARILY_OVERLOADED, Duration.ofSeconds(30))));

            TaskData firstAfter = task(fixture.first.store.getRun(firstRun.getId()));
            TaskData secondAfter = task(fixture.first.store.getRun(secondRun.getId()));
            assertEquals(java.util.Set.of("DELAYED", "DEAD"),
                    java.util.Set.of(firstAfter.getStatus(), secondAfter.getStatus()));
            TaskData delayed = "DELAYED".equals(firstAfter.getStatus()) ? firstAfter : secondAfter;
            TaskData dead = delayed == firstAfter ? secondAfter : firstAfter;
            assertEquals(RejectionReason.DELAYED_BACKLOG_FULL, dead.getRejectionReason());
            assertEquals(0, dead.getRetryCount());
            assertTrue(fixture.attempts().listByTask(dead.getId()).isEmpty());
            assertEquals(1, fixture.delayedCount());
            assertThrows(DelayedBacklogFullException.class, () -> fixture.run(null));
            assertEquals(2, fixture.db.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs", Integer.class));

            TaskEvent cancel = TaskEvent.local(TaskEvent.Type.CANCEL_DELAYED, delayed, null, Instant.EPOCH, null)
                    .withScope(fixture.first.scope);
            assertTrue(fixture.first.store.applyTaskEvent(cancel).isApplied());
            assertFalse(fixture.first.store.applyTaskEvent(cancel).isApplied());
            assertEquals(0, fixture.delayedCount());
            var replay = fixture.first.store.applyTaskEvent(TaskEvent.manualRetry(dead, dead.getVersion(),
                    Instant.now(), "capacity returned", null).withScope(fixture.first.scope));
            assertTrue(replay.isApplied(), replay.getMessage());
            assertEquals("READY", replay.getTask().getStatus());
            assertNull(replay.getTask().getRejectionReason());
            assertEquals(dead.getExecutionId(), replay.getTask().getExecutionId());
            assertEquals(0, replay.getTask().getCurrentAttemptNo());
            assertEquals(0, fixture.delayedCount());
            assertTrue(fixture.db.jdbc.queryForObject("SELECT previous_error_message FROM ast_task_manual_retries "
                    + "WHERE task_id=?", String.class, dead.getId()).contains("DELAYED_BACKLOG_FULL"));
            assertNotNull(fixture.run(null));
        }
    }

    @Test
    void failedTaskCommitRollsBackSlotAndAnotherBucketCanProceedIndependently() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.buckets.initializeForSession(64, List.of("p4m4-a"), fixture.first.session, 64);
            RunData run = fixture.run(null);
            TaskData ready = task(run);
            fixture.db.jdbc.execute("""
                    CREATE TRIGGER p5m4_reject_slot BEFORE UPDATE ON ast_buckets FOR EACH ROW
                    BEGIN
                        IF NEW.delayed_task_count > OLD.delayed_task_count THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test-owned failure during delay write';
                        END IF;
                    END
                    """);
            try {
                assertThrows(org.springframework.dao.DataAccessException.class, () -> fixture.delay(ready));
                assertEquals("READY", task(fixture.first.store.getRun(run.getId())).getStatus());
                assertEquals(0, fixture.delayedCount());
            } finally {
                fixture.db.jdbc.execute("DROP TRIGGER p5m4_reject_slot");
            }

            String trigger;
            do {
                trigger = fixture.first.store.createTrigger("other", Instant.now());
            } while (fixture.buckets.bucketFor(trigger) == fixture.first.scope.getBucketId());
            int otherBucket = fixture.buckets.bucketFor(trigger);
            Owner other = new Owner(fixture, fixture.first.session, fixture.ownership.bindInitialOwnership(
                    fixture.ownership.getOwnership(otherBucket), fixture.first.session).getOwnership());
            assertTrue(fixture.ownership.activate(other.scope, other.session).isApplied());
            other.store.saveDraft(trigger, "{}", Instant.now());
            other.store.publish(trigger, ignored -> { }, Instant.now());
            other.store.setEnabled(trigger, true, Instant.now());
            TaskData delayed = fixture.delay(ready);
            fixture.db.jdbc.execute("""
                    CREATE TRIGGER p5m4_reject_aggregate BEFORE UPDATE ON ast_jobs FOR EACH ROW
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test-owned failure after releasing slot'
                    """);
            try {
                TaskEvent cancel = TaskEvent.local(TaskEvent.Type.CANCEL_DELAYED, delayed, null, Instant.EPOCH, null)
                        .withScope(fixture.first.scope);
                assertThrows(org.springframework.dao.DataAccessException.class,
                        () -> fixture.first.store.applyTaskEvent(cancel));
                assertEquals("DELAYED", task(fixture.first.store.getRun(run.getId())).getStatus());
                assertEquals(1, fixture.delayedCount());
            } finally {
                fixture.db.jdbc.execute("DROP TRIGGER p5m4_reject_aggregate");
            }
            try (var lock = fixture.db.source.getConnection()) {
                lock.setAutoCommit(false);
                try (var statement = lock.prepareStatement("SELECT id FROM ast_buckets WHERE id=? FOR UPDATE")) {
                    statement.setInt(1, fixture.first.scope.getBucketId());
                    try (var row = statement.executeQuery()) {
                        assertTrue(row.next());
                        TaskData independent = task(other.store.createRun(trigger, Instant.now()));
                        assertTrue(other.store.applyTaskEvent(TaskEvent.capacityDelay(independent,
                                DelayReason.TEMPORARILY_OVERLOADED, Duration.ofSeconds(30))
                                .withScope(other.scope)).isApplied());
                    }
                } finally {
                    lock.rollback();
                }
            }
            assertEquals(1, fixture.delayedCount());
        }
    }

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
    void delayedTaskSurvivesTakeoverAndOnlyCurrentGrantReleasesTheSameVersionOnce() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData ready = task(run);
            TaskData delayed = fixture.delay(ready);
            assertEquals("DELAYED", delayed.getStatus());
            assertEquals(1L, delayed.getDelayCount());
            assertEquals(ready.getExecutionId(), delayed.getExecutionId());
            assertNotNull(delayed.getNextDispatchAt());
            assertEquals("READY", fixture.first.store.getRun(run.getId()).getStatus());
            assertTrue(fixture.first.store.dueDelayedTaskCandidates(fixture.first.store.databaseObservationTime(),
                    null, null, 10).isEmpty());
            assertFalse(fixture.first.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DELAY_DUE,
                    delayed, null, delayed.getNextDispatchAt(), null).withScope(fixture.first.scope)).isApplied(),
                    "Moving the caller's clock forward must not release an unexpired delay");

            Owner next = fixture.takeover("p4m4-b");
            assertTrue(next.store.recoverOwnedBucket(next.scope));
            assertEquals(delayed.getNextDispatchAt(), task(next.store.getRun(run.getId())).getNextDispatchAt());
            fixture.db.jdbc.update("UPDATE ast_tasks SET next_dispatch_at_ms=" + FailoverTestSchema.NOW
                    + "-1 WHERE id=?", delayed.getId());
            assertTrue(next.store.dueDelayedTaskCandidates(next.store.databaseObservationTime(), null, null, 10).isEmpty());
            assertTrue(fixture.ownership.activate(next.scope, next.session).isApplied());
            ScopedTaskCandidate candidate = next.store.dueDelayedTaskCandidates(next.store.databaseObservationTime(),
                    null, null, 10).get(0);
            TaskEvent release = TaskEvent.local(TaskEvent.Type.DELAY_DUE, candidate.getTask(), null,
                    Instant.EPOCH, null);
            assertEquals("BROKER_FENCED", fixture.first.store.applyTaskEvent(
                    release.withScope(fixture.first.scope)).getRejectionCode());
            assertEquals(1, fixture.delayedCount());

            assertEquals(1, race(next, release, release));
            assertEquals(0, fixture.delayedCount());
            TaskData resumed = task(next.store.getRun(run.getId()));
            assertEquals("READY", resumed.getStatus());
            assertNull(resumed.getNextDispatchAt());
            assertEquals(delayed.getVersion() + 1, resumed.getVersion());
            assertEquals(0, resumed.getCurrentAttemptNo());
            assertEquals(0, resumed.getRetryCount());
            assertTrue(fixture.attempts().listByTask(ready.getId()).isEmpty());
            assertFalse(next.store.applyTaskEvent(TaskEvent.capacityDelay(ready,
                    DelayReason.TEMPORARILY_OVERLOADED, Duration.ofMillis(1)).withScope(next.scope)).isApplied());
        }
    }

    @Test
    void releaseAndInternalCancellationOnlyApplyToOneDelayedVersion() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            fixture.delay(task(run));
            makeDue(fixture, task(run));
            TaskData delayed = task(fixture.first.store.getRun(run.getId()));
            assertEquals(1, race(fixture.first,
                    TaskEvent.local(TaskEvent.Type.DELAY_DUE, delayed, null, Instant.EPOCH, null),
                    TaskEvent.local(TaskEvent.Type.CANCEL_DELAYED, delayed, null, Instant.EPOCH, null)));
            TaskData settled = task(fixture.first.store.getRun(run.getId()));
            assertTrue(List.of("READY", "DEAD").contains(settled.getStatus()));
            assertEquals(0, fixture.delayedCount());
            assertEquals(delayed.getVersion() + 1, settled.getVersion());
            assertNull(settled.getNextDispatchAt());
            assertEquals(DelayReason.TEMPORARILY_OVERLOADED, settled.getDelayReason());
            assertTrue(fixture.attempts().listByTask(settled.getId()).isEmpty());
        }
    }

    @Test
    void delayedRetryKeepsDueTimeBudgetAndHistoryAndTimeoutWinsAtTheDeadline() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.run(null);
            TaskData running = fixture.start(fixture.first, task(run), "worker");
            assertTrue(fixture.first.store.applyTaskEvent(report(TaskEvent.Type.FAILED, running, null)
                    .withScope(fixture.first.scope)).isApplied());
            TaskData retry = task(fixture.first.store.getRun(run.getId()));
            assertEquals("RETRY_WAIT", retry.getStatus());
            var history = fixture.db.jdbc.queryForList("SELECT * FROM ast_task_attempts WHERE task_id=?", retry.getId());
            fixture.delay(retry);
            makeDue(fixture, retry);
            TaskData delayed = task(fixture.first.store.getRun(run.getId()));

            TaskTransitionResult released = fixture.first.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DELAY_DUE,
                    delayed, null, Instant.EPOCH, null).withScope(fixture.first.scope));
            assertTrue(released.isApplied());
            TaskData resumed = released.getTask();
            assertEquals("RETRY_WAIT", resumed.getStatus());
            assertEquals(retry.getNextRetryAt(), resumed.getNextRetryAt());
            assertEquals(retry.getRetryCount(), resumed.getRetryCount());
            assertEquals(retry.getExecutionId(), resumed.getExecutionId());

            fixture.delay(resumed);
            fixture.db.jdbc.update("UPDATE ast_tasks SET next_dispatch_at_ms=" + FailoverTestSchema.NOW + "-1,"
                    + "timeout_at_ms=" + FailoverTestSchema.NOW + "-1 WHERE id=?", retry.getId());
            TaskData expired = task(fixture.first.store.getRun(run.getId()));
            assertEquals(1, race(fixture.first,
                    TaskEvent.local(TaskEvent.Type.DELAY_DUE, expired, null, Instant.EPOCH, null),
                    TaskEvent.local(TaskEvent.Type.EXPIRE_UNASSIGNED, expired, null, Instant.EPOCH, null)));
            RunData finished = fixture.first.store.getRun(run.getId());
            TaskData dead = task(finished);
            assertEquals("FAILED", finished.getStatus());
            assertEquals("DEAD", dead.getStatus());
            assertEquals(DelayReason.TEMPORARILY_OVERLOADED, dead.getDelayReason());
            assertEquals(0, fixture.delayedCount());
            assertEquals(2L, dead.getDelayCount());
            assertEquals(retry.getRetryCount(), dead.getRetryCount());
            assertEquals(history, fixture.db.jdbc.queryForList("SELECT * FROM ast_task_attempts WHERE task_id=?", retry.getId()));
        }
    }

    private static void makeDue(Fixture fixture, TaskData task) {
        fixture.db.jdbc.update("UPDATE ast_tasks SET next_dispatch_at_ms=" + FailoverTestSchema.NOW
                + "-1 WHERE id=?", task.getId());
    }

    private static long race(Owner owner, TaskEvent one, TaskEvent two) throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        CyclicBarrier bothRead = new CyclicBarrier(2);
        try {
            var first = executor.submit(() -> {
                bothRead.await(5, TimeUnit.SECONDS);
                return owner.store.applyTaskEvent(one.withScope(owner.scope));
            });
            var second = executor.submit(() -> {
                bothRead.await(5, TimeUnit.SECONDS);
                return owner.store.applyTaskEvent(two.withScope(owner.scope));
            });
            return List.of(first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS)).stream()
                    .filter(TaskTransitionResult::isApplied).count();
        } finally {
            executor.shutdownNow();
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
            store = new JdbcTaskStore(fixture.db.source, session, authorization, Duration.ofMinutes(2), true,
                    fixture.maxDelayCount);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final FailoverTestSchema db = new FailoverTestSchema("22");
        private final JdbcBucketStore buckets = new JdbcBucketStore(db.source);
        private final JdbcBucketOwnershipRepository ownership = new JdbcBucketOwnershipRepository(db.source, Duration.ofMinutes(2));
        private final List<BrokerSession> sessions = new ArrayList<>();
        private final Owner first;
        private final String triggerId;
        private final int maxDelayCount;

        private Fixture() {
            this(TaskStateMachine.DEFAULT_MAX_DELAY_COUNT);
        }

        private Fixture(int maxDelayCount) {
            this.maxDelayCount = maxDelayCount;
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
            TaskData assigned = allocate(owner, task, worker);
            TaskTransitionResult started = owner.store.applyTaskEvent(report(TaskEvent.Type.STARTED, assigned, null)
                    .withScope(owner.scope));
            assertTrue(started.isApplied());
            return started.getTask();
        }

        private TaskData allocate(Owner owner, TaskData task, String worker) {
            TaskTransitionResult assigned = owner.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH,
                    task, worker, Instant.now(), null).withScope(owner.scope));
            assertTrue(assigned.isApplied());
            return assigned.getTask();
        }

        private TaskData delay(TaskData task) {
            TaskTransitionResult deferred = first.store.applyTaskEvent(TaskEvent.capacityDelay(task,
                    DelayReason.TEMPORARILY_OVERLOADED, Duration.ofSeconds(30)).withScope(first.scope));
            assertTrue(deferred.isApplied(), deferred.getMessage());
            return deferred.getTask();
        }

        private long delayedCount() {
            return db.jdbc.queryForObject("SELECT delayed_task_count FROM ast_buckets WHERE id=?", Long.class,
                    first.scope.getBucketId());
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
