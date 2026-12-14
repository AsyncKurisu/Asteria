package dev.asteria.storage;

import dev.asteria.storage.retry.RetryPolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static dev.asteria.storage.TaskEvent.Type.*;
import static org.junit.jupiter.api.Assertions.*;

class TaskDelayStateMachineTest {
    private static final Instant NOW = Instant.parse("2026-12-11T00:00:00Z");
    private static final Duration WAIT = Duration.ofMillis(250);
    private final TaskStateMachine machine = new TaskStateMachine();

    @Test
    void workerQueueRejectionPreservesPhysicalHistoryWithoutChargingRetryBudget() {
        TaskData ready = ready(NOW.plusSeconds(10));
        TaskTransitionResult allocated = apply(ready, null,
                TaskEvent.local(PREPARE_DISPATCH, ready, "worker", NOW, null));
        TaskEvent full = TaskEvent.workerCapacityRejected(allocated.getTask(), WAIT).atDatabaseTime(NOW);
        TaskTransitionResult rejected = apply(allocated.getTask(), allocated.getAttempt(), full);
        assertTrue(rejected.isApplied());
        assertEquals("DELAYED", rejected.getTask().getStatus());
        assertEquals(DelayReason.WORKER_QUEUE_FULL, rejected.getTask().getDelayReason());
        assertEquals(NOW.plus(WAIT), rejected.getTask().getNextDispatchAt());
        assertEquals(1, rejected.getTask().getDelayCount());
        assertEquals(0, rejected.getTask().getRetryCount());
        assertEquals(1, rejected.getTask().getCurrentAttemptNo());
        assertEquals(AttemptStatus.FAILED, rejected.getAttempt().getStatus());
        assertEquals("REJECTED_BEFORE_START", rejected.getAttempt().getErrorCode());
        assertEquals(allocated.getAttempt().getFencingToken(), rejected.getAttempt().getFencingToken());
        assertNull(rejected.getAttempt().getStartedTime());
        assertFalse(apply(rejected.getTask(), rejected.getAttempt(), full).isApplied());

        TaskData released = apply(rejected.getTask(), rejected.getAttempt(), TaskEvent.local(DELAY_DUE,
                rejected.getTask(), null, NOW.plus(WAIT), null)).getTask();
        var replacement = apply(released, rejected.getAttempt(),
                TaskEvent.local(PREPARE_DISPATCH, released, "worker", NOW.plus(WAIT), null));
        assertEquals(2, replacement.getAttempt().getAttemptNo());
        assertEquals(ready.getExecutionId(), replacement.getTask().getExecutionId());
        assertEquals(ready.getTimeoutAt(), replacement.getTask().getTimeoutAt());
    }

    @Test
    void refusedDispatchChecksTimingManualExecutionAndBothCapacityLimits() {
        TaskStateMachine bounded = new TaskStateMachine(1);
        TaskData ready = ready(NOW.plusSeconds(1));
        TaskData firstDelay = bounded.transition(ready, null, delay(ready, NOW),
                RetryPolicy.fixed(0, 0), () -> 0.5).getTask();
        TaskData released = bounded.transition(firstDelay, null, TaskEvent.local(DELAY_DUE, firstDelay, null,
                NOW.plus(WAIT), null), RetryPolicy.fixed(0, 0), () -> 0.5).getTask();
        assertEquals(RejectionReason.CAPACITY_DELAY_LIMIT_EXHAUSTED,
                bounded.transition(released, null, delay(released, NOW.plus(WAIT)), RetryPolicy.fixed(0, 0),
                        () -> 0.5).getTask().getRejectionReason());
        TaskTransitionResult allocated = apply(released, null, TaskEvent.local(PREPARE_DISPATCH,
                released, "worker", NOW.plus(WAIT), null));
        TaskEvent refused = TaskEvent.workerCapacityRejected(allocated.getTask(), WAIT)
                .atDatabaseTime(NOW.plus(WAIT));
        assertEquals(RejectionReason.CAPACITY_DELAY_LIMIT_EXHAUSTED,
                bounded.transition(allocated.getTask(), allocated.getAttempt(), refused,
                        RetryPolicy.fixed(1, 0), () -> 0.5, false, null, refused.getNow(),
                        Duration.ofSeconds(30), false).getTask().getRejectionReason());
        assertEquals(RejectionReason.DELAYED_BACKLOG_FULL,
                machine.transition(allocated.getTask(), allocated.getAttempt(), refused,
                        RetryPolicy.fixed(1, 0), () -> 0.5, false, null, refused.getNow(),
                        Duration.ofSeconds(30), false).getTask().getRejectionReason());
        assertEquals(RejectionReason.WORKER_QUEUE_FULL,
                bounded.transition(allocated.getTask(), allocated.getAttempt(), refused,
                        RetryPolicy.fixed(1, 0), () -> 0.5, true, null, refused.getNow(),
                        Duration.ofSeconds(30), false).getTask().getRejectionReason());
        TaskTransitionResult tooLate = apply(allocated.getTask(), allocated.getAttempt(),
                refused.atDatabaseTime(ready.getTimeoutAt()));
        assertEquals("Task timeout elapsed before execution", tooLate.getTask().getErrorMessage());
        assertEquals("REJECTED_BEFORE_START", tooLate.getAttempt().getErrorCode());
        assertNull(tooLate.getTask().getRejectionReason());
        assertFalse(apply(allocated.getTask(), allocated.getAttempt(),
                refused.atDatabaseTime(allocated.getAttempt().getLeaseExpireAt())).isApplied());
        var accepted = apply(allocated.getTask(), allocated.getAttempt(), TaskEvent.local(DISPATCH_ACK,
                allocated.getTask(), "worker", NOW.plus(WAIT), null));
        assertFalse(apply(accepted.getTask(), accepted.getAttempt(), refused).isApplied());
        assertFalse(apply(accepted.getTask(), accepted.getAttempt(),
                TaskEvent.workerCapacityRejected(accepted.getTask(), WAIT).atDatabaseTime(NOW.plus(WAIT))).isApplied());
    }

    @Test
    void fullBacklogEndsUnassignedExecutionWithoutAnAttemptOrRetry() {
        TaskData ready = ready(NOW.plusSeconds(1));
        TaskData rejected = machine.transition(ready, null, delay(ready, NOW),
                RetryPolicy.fixed(1, 100), () -> fail("Capacity rejection must not draw retry jitter"),
                false, null, NOW, Duration.ofSeconds(30), false).getTask();
        assertEquals("DEAD", rejected.getStatus());
        assertEquals(RejectionReason.DELAYED_BACKLOG_FULL, rejected.getRejectionReason());
        assertEquals(NOW, rejected.getDeadAt());
        assertEquals(ready.getExecutionId(), rejected.getExecutionId());
        assertEquals(ready.getTimeoutAt(), rejected.getTimeoutAt());
        assertEquals(0, rejected.getRetryCount());
        assertEquals(0, rejected.getCurrentAttemptNo());
        assertEquals(0, rejected.getDelayCount());
        assertNull(rejected.getNextDispatchAt());
        assertTrue(rejected.getErrorMessage().contains("TEMPORARILY_OVERLOADED"));

        TaskData timedOut = machine.transition(ready, null, delay(ready, ready.getTimeoutAt()),
                RetryPolicy.fixed(1, 100), () -> 0.5, false, null, ready.getTimeoutAt(),
                Duration.ofSeconds(30), false).getTask();
        assertEquals("DEAD", timedOut.getStatus());
        assertEquals("Task timeout elapsed before execution", timedOut.getErrorMessage());
        assertNull(timedOut.getRejectionReason());
    }

    @Test
    void readyDelaysUntilDatabaseTimeWithoutChangingExecutionIdentityOrCreatingAttempt() {
        TaskData ready = ready(null);
        TaskTransitionResult delayed = apply(ready, null, delay(ready, NOW));
        assertTrue(delayed.isApplied());
        assertEquals("DELAYED", delayed.getTask().getStatus());
        assertEquals(DelayReason.TEMPORARILY_OVERLOADED, delayed.getTask().getDelayReason());
        assertEquals(NOW.plus(WAIT), delayed.getTask().getNextDispatchAt());
        assertEquals(1, delayed.getTask().getDelayCount());
        assertEquals(3, delayed.getTask().getVersion());
        assertEquals(ready.getExecutionId(), delayed.getTask().getExecutionId());
        assertEquals(0, delayed.getTask().getRetryCount());
        assertEquals(0, delayed.getTask().getCurrentAttemptNo());
        assertNull(delayed.getAttempt());
        assertFalse(apply(delayed.getTask(), null, delay(ready, NOW)).isAccepted());
        assertFalse(apply(delayed.getTask(), null,
                TaskEvent.local(DELAY_DUE, delayed.getTask(), null, NOW.plusMillis(249), null)).isAccepted());

        TaskEvent due = TaskEvent.local(DELAY_DUE, delayed.getTask(), null, NOW.plus(WAIT), null);
        TaskData released = apply(delayed.getTask(), null, due).getTask();
        assertEquals("READY", released.getStatus());
        assertNull(released.getNextDispatchAt());
        assertEquals(1, released.getDelayCount());
        assertEquals(DelayReason.TEMPORARILY_OVERLOADED, released.getDelayReason());
        assertFalse(apply(released, null, due).isAccepted());
        assertFalse(apply(released, null, TaskEvent.local(CANCEL_DELAYED,
                delayed.getTask(), null, NOW.plus(WAIT), null)).isAccepted());
        TaskData delayedAgain = apply(released, null, delay(released, NOW.plus(WAIT))).getTask();
        assertEquals(2, delayedAgain.getDelayCount());
    }

    @Test
    void retryDelayPreservesOriginalDueTimeBudgetAndHistoricalFailure() {
        TaskData ready = ready(NOW.plusSeconds(10));
        var allocated = apply(ready, null, TaskEvent.local(PREPARE_DISPATCH, ready, "worker", NOW, null));
        var failed = apply(allocated.getTask(), allocated.getAttempt(), TaskEvent.local(DISPATCH_REJECTED,
                allocated.getTask(), "worker", NOW, "queue full"));
        TaskData retry = failed.getTask();
        Instant retryDue = retry.getNextRetryAt();
        assertFalse(apply(retry, failed.getAttempt(), delay(retry, NOW)).isAccepted());

        var delayed = apply(retry, failed.getAttempt(), delay(retry, retryDue));
        assertTrue(delayed.isApplied());
        assertEquals(retryDue, delayed.getTask().getNextRetryAt());
        assertEquals(retry.getRetryCount(), delayed.getTask().getRetryCount());
        assertEquals(retry.getTimeoutAt(), delayed.getTask().getTimeoutAt());
        assertSame(failed.getAttempt(), delayed.getAttempt());
        assertFalse(apply(delayed.getTask(), delayed.getAttempt(), TaskEvent.local(PREPARE_RETRY,
                delayed.getTask(), "worker", retryDue, null)).isAccepted());
        TaskEvent staleSuccess = TaskEvent.report(SUCCESS, retry.getId(), retry.getJobId(), retry.getExecutionId(),
                1, retry.getLastFencingToken(), "worker", retryDue, "{}", null, null, false, null);
        assertFalse(apply(delayed.getTask(), delayed.getAttempt(), staleSuccess).isAccepted());

        var released = apply(delayed.getTask(), delayed.getAttempt(), TaskEvent.local(DELAY_DUE,
                delayed.getTask(), null, retryDue.plus(WAIT), null));
        assertEquals("RETRY_WAIT", released.getTask().getStatus());
        assertEquals(retryDue, released.getTask().getNextRetryAt());
        assertEquals(1, released.getTask().getRetryCount());
        assertSame(failed.getAttempt(), released.getAttempt());

        var next = apply(released.getTask(), released.getAttempt(), TaskEvent.local(PREPARE_RETRY,
                released.getTask(), "worker", retryDue.plus(WAIT), null));
        assertEquals(2, next.getAttempt().getAttemptNo());
        assertEquals(retry.getExecutionId(), next.getTask().getExecutionId());
        assertEquals(1, next.getTask().getDelayCount());
        assertNull(next.getTask().getDelayReason());
        assertEquals("queue full", failed.getAttempt().getErrorMessage());
    }

    @Test
    void totalDeadlineWinsAtEqualityAndInternalCancellationIsVersioned() {
        TaskData ready = ready(NOW.plusMillis(50));
        var delayed = apply(ready, null, delay(ready, NOW));
        TaskData waiting = delayed.getTask();
        assertEquals(ready.getTimeoutAt(), waiting.getNextDispatchAt());
        TaskEvent cancellation = TaskEvent.local(CANCEL_DELAYED, waiting, null, NOW.plusMillis(49), null);
        TaskEvent due = TaskEvent.local(DELAY_DUE, waiting, null, NOW.plusMillis(50), null);
        TaskData cancelled = apply(waiting, null, cancellation).getTask();
        assertEquals("DEAD", cancelled.getStatus());
        assertTrue(cancelled.getErrorMessage().toLowerCase(java.util.Locale.ROOT).contains("cancel"));
        assertEquals(waiting.getDelayReason(), cancelled.getDelayReason());
        assertNull(cancelled.getNextDispatchAt());
        assertFalse(apply(cancelled, null, due).isAccepted());

        var expired = apply(waiting, null, due);
        assertTrue(expired.isApplied());
        assertEquals("DEAD", expired.getTask().getStatus());
        assertTrue(expired.getTask().getErrorMessage().contains("timeout"));
        assertEquals(waiting.getDelayReason(), expired.getTask().getDelayReason());
        assertNull(expired.getAttempt());
        assertEquals(expired.getTask().getErrorMessage(), apply(waiting, null, TaskEvent.local(CANCEL_DELAYED,
                waiting, null, NOW.plusMillis(50), null)).getTask().getErrorMessage());
        assertEquals(expired.getTask().getErrorMessage(), apply(waiting, null, TaskEvent.local(EXPIRE_UNASSIGNED,
                waiting, null, NOW.plusMillis(50), null)).getTask().getErrorMessage());
        assertFalse(apply(expired.getTask(), null, cancellation).isAccepted());
    }

    @Test
    void capturesDelayAcrossScopeAndTimeRebindingAndClearsReasonWhenLeavingTheDispatchCycle() {
        TaskData ready = ready(null);
        BucketWriteScope grant = new BucketWriteScope(1, "broker", "session", 1);
        TaskEvent event = TaskEvent.capacityDelay(ready, DelayReason.BROKER_DISPATCH_QUEUE_FULL, WAIT)
                .withScope(grant).atDatabaseTime(NOW);
        assertSame(grant, event.getScope());
        assertThrows(IllegalStateException.class, () -> event.withScope(
                new BucketWriteScope(1, "replacement", "different-session", 2)));
        TaskData delayed = apply(ready, null, event).getTask();
        assertEquals(DelayReason.BROKER_DISPATCH_QUEUE_FULL, delayed.getDelayReason());
        TaskData released = apply(delayed, null, TaskEvent.local(DELAY_DUE, delayed, null, NOW.plus(WAIT), null))
                .getTask();
        TaskData failedRouting = apply(released, null, TaskEvent.local(ROUTING_FAILED, released, null,
                NOW.plus(WAIT), "No eligible Worker")).getTask();
        assertEquals("RETRY_WAIT", failedRouting.getStatus());
        assertNull(failedRouting.getDelayReason());
        assertEquals(1, failedRouting.getDelayCount());
        TaskData cancelled = apply(delayed, null, TaskEvent.local(CANCEL_DELAYED, delayed, null, NOW, null)).getTask();
        TaskData manuallyReopened = apply(cancelled, null, TaskEvent.manualRetry(cancelled, cancelled.getVersion(),
                NOW, "capacity repaired", null)).getTask();
        assertEquals("READY", manuallyReopened.getStatus());
        assertEquals(1, manuallyReopened.getDelayCount());
        assertNull(manuallyReopened.getDelayReason());
    }

    @Test
    void allocationAfterReleaseChecksLockedDatabaseDeadlineAndDelayArithmeticCannotWrap() {
        TaskData ready = ready(NOW.plusSeconds(1));
        var delayed = apply(ready, null, delay(ready, NOW));
        TaskData released = apply(delayed.getTask(), null, TaskEvent.local(DELAY_DUE,
                delayed.getTask(), null, NOW.plus(WAIT), null)).getTask();
        var lateAllocation = machine.transition(released, null, TaskEvent.local(PREPARE_DISPATCH,
                        released, "worker", NOW.plus(WAIT), null), RetryPolicy.fixed(1, 100), () -> 0.5,
                false, null, ready.getTimeoutAt(), Duration.ofSeconds(30));
        assertFalse(lateAllocation.isAccepted());
        assertNull(lateAllocation.getAttempt());

        TaskData neverExpires = ready(null);
        var nearLimit = apply(neverExpires, null, delay(neverExpires, Instant.ofEpochMilli(Long.MAX_VALUE - 2)));
        assertEquals(Instant.ofEpochMilli(Long.MAX_VALUE), nearLimit.getTask().getNextDispatchAt());
        assertThrows(IllegalArgumentException.class, () -> TaskEvent.capacityDelay(ready,
                DelayReason.TEMPORARILY_OVERLOADED, Duration.ofNanos(999_999)));
    }

    @Test
    void totalDeadlineAfterReleaseTakesPrecedenceOverOrdinaryRoutingFailure() {
        Instant deadline = NOW.plusSeconds(1);
        TaskData ready = ready(deadline);
        TaskData delayed = apply(ready, null, delay(ready, NOW)).getTask();
        TaskData released = apply(delayed, null, TaskEvent.local(DELAY_DUE, delayed, null,
                NOW.plus(WAIT), null)).getTask();
        var expired = apply(released, null, TaskEvent.local(ROUTING_FAILED, released, null,
                deadline, "No eligible Worker"));
        assertTrue(expired.isApplied());
        assertEquals("DEAD", expired.getTask().getStatus());
        assertEquals("Task timeout elapsed before execution", expired.getTask().getErrorMessage());
        assertEquals(DelayReason.TEMPORARILY_OVERLOADED, expired.getTask().getDelayReason());
        assertEquals(1, expired.getTask().getDelayCount());
        assertEquals(0, expired.getTask().getRetryCount());
        assertNull(expired.getAttempt());
    }

    @Test
    void ordinaryAllocationKeepsItsEventClockWhileTheLeaseStartsAtDatabaseTime() {
        Instant deadline = NOW.plusSeconds(1);
        TaskData ready = ready(deadline);
        var allocated = machine.transition(ready, null, TaskEvent.local(PREPARE_DISPATCH,
                        ready, "worker", NOW, null), RetryPolicy.fixed(1, 100), () -> 0.5,
                false, null, deadline, Duration.ofSeconds(30));
        assertTrue(allocated.isApplied());
        assertEquals(deadline, allocated.getAttempt().getDispatchedTime());
        assertEquals(deadline.plusSeconds(30), allocated.getAttempt().getLeaseExpireAt());
    }

    private static TaskData ready(Instant timeoutAt) {
        return new TaskData("task", "job", "execution", 0, null, "worker", "READY", null,
                null, null, NOW, null, null, 0, timeoutAt, null, NOW, 2);
    }

    private static TaskEvent delay(TaskData task, Instant databaseTime) {
        return TaskEvent.capacityDelay(task, DelayReason.TEMPORARILY_OVERLOADED, WAIT).atDatabaseTime(databaseTime);
    }

    private TaskTransitionResult apply(TaskData task, TaskAttempt attempt, TaskEvent event) {
        return machine.transition(task, attempt, event, RetryPolicy.fixed(1, 100), () -> 0.5);
    }
}
