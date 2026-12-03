package dev.asteria.storage;

import dev.asteria.storage.retry.RetryPolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static dev.asteria.storage.TaskEvent.Type.*;
import static org.junit.jupiter.api.Assertions.*;

class AttemptRecoveryStateMachineTest {
    private final Instant now = Instant.parse("2026-10-29T00:00:00Z");
    private final TaskStateMachine machine = new TaskStateMachine();

    @Test
    void expiredActiveAndUncertainAttemptsLoseOwnershipOnceAndKeepHistory() {
        for (String state : List.of("DISPATCHING", "DISPATCHED", "RUNNING", "CANCEL_REQUESTED", "UNKNOWN")) {
            TaskTransitionResult current = allocated(state, null, 1);
            TaskEvent expiry = TaskEvent.leaseExpired(current.getTask(), current.getAttempt(), now.plusSeconds(3));
            TaskTransitionResult lost = transition(current, expiry, false);
            assertTrue(lost.isApplied(), state);
            assertEquals(AttemptStatus.LOST, lost.getAttempt().getStatus());
            assertEquals("LEASE_EXPIRED", lost.getAttempt().getErrorCode());
            assertEquals(now.plusSeconds(3), lost.getAttempt().getFinishedTime());
            assertEquals(current.getAttempt().getCancelRequestedAt(), lost.getAttempt().getCancelRequestedAt());
            assertEquals(current.getAttempt().getLeaseExpireAt(), lost.getAttempt().getLeaseExpireAt());
            assertEquals(1L, lost.getAttempt().getFencingToken());
            assertEquals(2, lost.getTask().getLastFencingToken());
            assertEquals("RETRY_WAIT", lost.getTask().getStatus());
            assertEquals(1, lost.getTask().getRetryCount());
            assertFalse(transition(lost, expiry, false).isApplied());
            assertFalse(transition(lost, report(SUCCESS, current.getTask(), now.plusSeconds(3)), false).isAccepted());

            TaskTransitionResult retry = transition(lost, TaskEvent.local(PREPARE_RETRY, lost.getTask(),
                    "worker-2", lost.getTask().getNextRetryAt(), null), false);
            assertTrue(retry.isApplied());
            assertEquals(2, retry.getTask().getCurrentAttemptNo());
            assertEquals(3L, retry.getAttempt().getFencingToken());
            assertEquals(lost.getTask().getExecutionId(), retry.getTask().getExecutionId());
            assertEquals(AttemptStatus.LOST, lost.getAttempt().getStatus());
        }
    }

    @Test
    void validLeaseAndOrdinaryLocalFactoryCannotRevokeAuthority() {
        TaskTransitionResult current = allocated("RUNNING", null, 1);
        assertFalse(transition(current, TaskEvent.leaseExpired(current.getTask(), current.getAttempt(),
                now.plusMillis(2999)), false).isApplied());
        assertFalse(transition(current, TaskEvent.local(LEASE_EXPIRED, current.getTask(), "worker",
                now.plusSeconds(3), null), false).isApplied());
        assertFalse(transition(current, report(LEASE_EXPIRED, current.getTask(), now.plusSeconds(3)), false).isApplied());
    }

    @Test
    void deadlineManualModeAndTokenExhaustionStillRevokeButDoNotRetry() {
        for (TaskTransitionResult current : List.of(allocated("RUNNING", now.plusSeconds(2), 1),
                allocated("UNKNOWN", null, Long.MAX_VALUE))) {
            TaskTransitionResult lost = transition(current, TaskEvent.leaseExpired(current.getTask(),
                    current.getAttempt(), now.plusSeconds(3)), false);
            assertEquals(AttemptStatus.LOST, lost.getAttempt().getStatus());
            assertEquals("DEAD", lost.getTask().getStatus());
            assertEquals(0, lost.getTask().getRetryCount());
            assertTrue(lost.getTask().getLastFencingToken() > 0);
        }
        var current = allocated("RUNNING", null, 1);
        var manual = transition(current, TaskEvent.leaseExpired(current.getTask(), current.getAttempt(),
                now.plusSeconds(3)), true);
        assertEquals("DEAD", manual.getTask().getStatus());
        assertEquals(0, manual.getTask().getRetryCount());
    }

    @Test
    void newReportsCannotCommitAfterExpiryButCommittedTerminalDuplicatesRemainReadOnly() {
        var current = allocated("RUNNING", null, 1);
        assertEquals(TransitionDisposition.REJECTED,
                transition(current, report(SUCCESS, current.getTask(), now.plusSeconds(3)), false).getDisposition());
        var success = transition(current, report(SUCCESS, current.getTask(), now.plusSeconds(1)), false);
        assertTrue(success.isApplied());
        var duplicate = transition(success, report(SUCCESS, success.getTask(), now.plusSeconds(4)), false);
        assertEquals(TransitionDisposition.DUPLICATE, duplicate.getDisposition());
        assertSame(success.getTask(), duplicate.getTask());
    }

    private TaskTransitionResult allocated(String state, Instant deadline, long token) {
        Instant started = List.of("RUNNING", "UNKNOWN", "CANCEL_REQUESTED").contains(state) ? now : null;
        Instant cancel = "CANCEL_REQUESTED".equals(state) ? now.plusMillis(1) : null;
        TaskData task = new TaskData("task", "job", "execution", 1, "worker", null, state,
                null, null, null, now, started, null, 0, deadline, cancel, now, 1,
                null, null, token);
        TaskAttempt attempt = new TaskAttempt("attempt", "task", 1, "worker", AttemptStatus.valueOf(state),
                now, started, null, null, null, null, null, cancel, now, now,
                token, now.plusSeconds(3), 0);
        return new TaskTransitionResult(TransitionDisposition.APPLIED, task, attempt, "fixture");
    }

    private TaskTransitionResult transition(TaskTransitionResult current, TaskEvent event, boolean manual) {
        return machine.transition(current.getTask(), current.getAttempt(), event, RetryPolicy.fixed(2, 10),
                () -> 0.5, manual, null, event.getNow(), Duration.ofSeconds(3));
    }

    private TaskEvent report(TaskEvent.Type type, TaskData task, Instant time) {
        return TaskEvent.report(type, task.getId(), task.getJobId(), task.getExecutionId(), task.getCurrentAttemptNo(), Math.max(1, task.getLastFencingToken()),
                "worker", time, type == SUCCESS ? "{}" : null, null, null, false, null);
    }
}
