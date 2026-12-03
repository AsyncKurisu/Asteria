package dev.asteria.storage;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static dev.asteria.storage.TaskEvent.Type.*;
import static org.junit.jupiter.api.Assertions.*;

class TaskStateMachineTest {
    private final Instant now = Instant.parse("2026-10-21T00:00:00Z");
    private final TaskStateMachine machine = new TaskStateMachine();

    @Test
    void leaseAllocationUsesExplicitDatabaseTimeAndKeepsMetadataThroughTerminalAndManualRetry() {
        TaskData initial = initial(null);
        Instant databaseNow = now.plusSeconds(3600);
        var prepared = machine.transition(initial, null,
                TaskEvent.local(PREPARE_DISPATCH, initial, "worker", now, null),
                dev.asteria.storage.retry.RetryPolicy.fixed(0, 0), () -> 0.5, false, null,
                databaseNow, java.time.Duration.ofMillis(1250));
        assertEquals(1, prepared.getTask().getLastFencingToken());
        assertEquals(1L, prepared.getAttempt().getFencingToken());
        assertEquals(databaseNow, prepared.getAttempt().getDispatchedTime());
        assertEquals(databaseNow.plusMillis(1250), prepared.getAttempt().getLeaseExpireAt());
        var started = apply(prepared.getTask(), prepared.getAttempt(), report(STARTED,
                prepared.getTask(), null, null, null, false, null));
        var dead = machine.transition(started.getTask(), started.getAttempt(), report(FAILED,
                started.getTask(), null, "failure", null, true, null),
                dev.asteria.storage.retry.RetryPolicy.fixed(0, 0), () -> 0.5);
        var reopened = machine.transition(dead.getTask(), dead.getAttempt(), TaskEvent.manualRetry(
                dead.getTask(), dead.getTask().getVersion(), now, "repair", null),
                dev.asteria.storage.retry.RetryPolicy.fixed(0, 0), () -> 0.5, true, null);
        assertEquals(1, reopened.getTask().getLastFencingToken());
        assertEquals(prepared.getAttempt().getLeaseExpireAt(), reopened.getAttempt().getLeaseExpireAt());
        var next = machine.transition(reopened.getTask(), reopened.getAttempt(), TaskEvent.local(
                PREPARE_DISPATCH, reopened.getTask(), "worker", now, null),
                dev.asteria.storage.retry.RetryPolicy.fixed(0, 0), () -> 0.5, true, null,
                databaseNow.plusSeconds(5), java.time.Duration.ofMillis(1250));
        assertEquals(2, next.getTask().getCurrentAttemptNo());
        assertEquals(2L, next.getAttempt().getFencingToken());
        assertEquals(initial.getExecutionId(), next.getTask().getExecutionId());
        assertEquals(1L, prepared.getAttempt().getFencingToken());
    }

    @Test
    void leaseTimestampOverflowSettlesDeadWithoutAllocatingAnAttempt() {
        TaskData initial = initial(null);
        var result = machine.transition(initial, null, TaskEvent.local(PREPARE_DISPATCH,
                initial, "worker", now, null), dev.asteria.storage.retry.RetryPolicy.fixed(5, 10),
                () -> 0.5, false, null, Instant.ofEpochMilli(Long.MAX_VALUE), java.time.Duration.ofMillis(1));
        assertEquals("DEAD", result.getTask().getStatus());
        assertEquals(0, result.getTask().getLastFencingToken());
        assertEquals(0, result.getTask().getCurrentAttemptNo());
        assertNull(result.getAttempt());
    }

    @Test
    void localControlEventsRequireCapturedWorkerIdentity() {
        TaskData initial = initial(now.plusMillis(10));
        var dispatched = apply(initial, null, TaskEvent.local(PREPARE_DISPATCH, initial, "worker", now, null));
        var running = apply(dispatched.getTask(), dispatched.getAttempt(), report(STARTED,
                dispatched.getTask(), null, null, null, false, null));
        var cancelling = apply(running.getTask(), running.getAttempt(), TaskEvent.local(REQUEST_TIMEOUT,
                running.getTask(), "worker", now.plusMillis(10), null));
        for (TaskEvent.Type type : new TaskEvent.Type[]{DISPATCH_ACK, DISPATCH_REJECTED, DISPATCH_NOT_SENT, DISPATCH_UNKNOWN,
                CONNECTION_UNKNOWN, RESTART_UNKNOWN, REQUEST_TIMEOUT, STOP_UNKNOWN}) {
            TaskTransitionResult source = switch (type) {
                case DISPATCH_ACK, DISPATCH_REJECTED, DISPATCH_NOT_SENT, DISPATCH_UNKNOWN -> dispatched;
                case STOP_UNKNOWN -> cancelling;
                default -> running;
            };
            TaskEvent missingWorker = TaskEvent.local(type, source.getTask(), null,
                    now.plusMillis(10), "control event");
            assertEquals(TransitionDisposition.REJECTED,
                    apply(source.getTask(), source.getAttempt(), missingWorker).getDisposition(), type.name());
        }
    }

    @Test
    void queuedControlEventsCannotBypassVersionThroughReportFactory() {
        TaskData initial = initial(now.plusMillis(10));
        var dispatched = apply(initial, null, TaskEvent.local(PREPARE_DISPATCH, initial, "worker", now, null));
        for (TaskEvent.Type type : new TaskEvent.Type[]{DISPATCH_UNKNOWN, CONNECTION_UNKNOWN,
                DISPATCH_ACK, DISPATCH_REJECTED, DISPATCH_NOT_SENT, RESTART_UNKNOWN, STOP_UNKNOWN, REQUEST_TIMEOUT,
                PREPARE_DISPATCH, ROUTING_FAILED, PREPARE_RETRY, EXPIRE_UNASSIGNED}) {
            TaskEvent unversioned = report(type, dispatched.getTask(), null, "control event", null, false, null);
            assertEquals(TransitionDisposition.REJECTED,
                    apply(dispatched.getTask(), dispatched.getAttempt(), unversioned).getDisposition(), type.name());
        }
    }

    @Test
    void timeoutStopKeepsDiagnosticAndRepeatedNullErrorReportIsReadOnly() {
        TaskData initial = initial(now.plusMillis(10));
        var dispatched = apply(initial, null, TaskEvent.local(PREPARE_DISPATCH, initial, "worker", now, null));
        var cancelling = apply(dispatched.getTask(), dispatched.getAttempt(), TaskEvent.local(REQUEST_TIMEOUT,
                dispatched.getTask(), "worker", now.plusMillis(10), null));
        TaskEvent stopped = report(STOPPED, cancelling.getTask(), null, null, null, true, "QUEUE_TIMEOUT");
        var terminal = apply(cancelling.getTask(), cancelling.getAttempt(), stopped);
        assertTrue(terminal.isApplied());
        assertEquals("Task execution stopped after timeout cancellation", terminal.getAttempt().getErrorMessage());
        assertEquals(terminal.getAttempt().getErrorMessage(), terminal.getTask().getErrorMessage());
        var duplicate = apply(terminal.getTask(), terminal.getAttempt(), stopped);
        assertEquals(TransitionDisposition.DUPLICATE, duplicate.getDisposition());
        assertEquals(terminal.getTask().getVersion(), duplicate.getTask().getVersion());
        assertSame(terminal.getAttempt(), duplicate.getAttempt());
    }

    @Test
    void localAcknowledgmentPreservesDispatchVersionAndCannotRegressStart() {
        TaskData task = initial(null);
        var dispatch = apply(task, null, TaskEvent.local(PREPARE_DISPATCH, task, "worker", now, null));
        TaskEvent ack = TaskEvent.local(DISPATCH_ACK, dispatch.getTask(), "worker", now, null);
        var acknowledged = apply(dispatch.getTask(), dispatch.getAttempt(), ack);
        assertTrue(acknowledged.isApplied());
        assertEquals("DISPATCHED", acknowledged.getTask().getStatus());
        var running = apply(dispatch.getTask(), dispatch.getAttempt(), report(STARTED,
                dispatch.getTask(), null, null, null, false, null));
        assertFalse(apply(running.getTask(), running.getAttempt(), ack).isAccepted());
        assertEquals("RUNNING", running.getTask().getStatus());
    }

    @Test
    void workerMismatchAndJobExecutionMismatchAreRejected() {
        var running = running(null);
        TaskData task = running.getTask();
        for (String[] identity : new String[][]{{"wrong-job", task.getExecutionId(), "worker"},
                {task.getJobId(), "wrong-execution", "worker"}, {task.getJobId(), task.getExecutionId(), "wrong-worker"}}) {
            TaskEvent event = TaskEvent.report(SUCCESS, task.getId(), identity[0], identity[1], 1, 1L, identity[2],
                    now, "{}", null, null, false, null);
            assertFalse(apply(task, running.getAttempt(), event).isAccepted());
        }
    }

    @Test
    void timeoutMustReachTotalDeadlineAndQueueStopCanConfirmWithoutStarted() {
        TaskData task = initial(now.plusMillis(100));
        var dispatch = apply(task, null, TaskEvent.local(PREPARE_DISPATCH, task, "worker", now, null));
        assertFalse(apply(dispatch.getTask(), dispatch.getAttempt(), TaskEvent.local(REQUEST_TIMEOUT,
                dispatch.getTask(), "worker", now.plusMillis(99), null)).isAccepted());
        var cancel = apply(dispatch.getTask(), dispatch.getAttempt(), TaskEvent.local(REQUEST_TIMEOUT,
                dispatch.getTask(), "worker", now.plusMillis(100), null));
        var stopped = apply(cancel.getTask(), cancel.getAttempt(), report(STOPPED, cancel.getTask(),
                null, null, null, true, "QUEUE_TIMEOUT"));
        assertTrue(stopped.isApplied());
        assertNull(stopped.getAttempt().getStartedTime());
        assertEquals("DEAD", stopped.getTask().getStatus());
        assertEquals(0, stopped.getTask().getRetryCount());
    }

    @Test
    void expiryDoesNotInventAttemptOrResetTotalDeadline() {
        TaskData task = initial(now);
        assertFalse(apply(task, null, TaskEvent.local(PREPARE_DISPATCH, task, "worker", now, null)).isAccepted());
        var expired = apply(task, null, TaskEvent.local(EXPIRE_UNASSIGNED, task, null, now, null));
        assertTrue(expired.isApplied());
        assertEquals("DEAD", expired.getTask().getStatus());
        assertEquals(now, expired.getTask().getTimeoutAt());
        assertNull(expired.getAttempt());
    }

    @Test
    void dispatchRejectNeedsOriginalVersionAndMustNotOverwriteRunning() {
        TaskData task = initial(null);
        var dispatch = apply(task, null, TaskEvent.local(PREPARE_DISPATCH, task, "worker", now, null));
        TaskEvent rejected = TaskEvent.local(DISPATCH_REJECTED, dispatch.getTask(), "worker", now, "capacity");
        var failed = apply(dispatch.getTask(), dispatch.getAttempt(), rejected);
        assertTrue(failed.isApplied());
        assertEquals(AttemptStatus.FAILED, failed.getAttempt().getStatus());
        assertEquals("RETRY_WAIT", failed.getTask().getStatus());
        var running = apply(dispatch.getTask(), dispatch.getAttempt(), report(STARTED,
                dispatch.getTask(), null, null, null, false, null));
        assertFalse(apply(running.getTask(), running.getAttempt(), rejected).isAccepted());
    }

    @Test
    void exhaustedBudgetAndElapsedDeadlinePreventRetry() {
        var running = running(now.plusMillis(10));
        TaskEvent failure = report(FAILED, running.getTask(), null, "failed", "stack", true, null);
        var exhausted = machine.transition(running.getTask(), running.getAttempt(), failure,
                dev.asteria.storage.retry.RetryPolicy.fixed(0, 10), () -> 0.5);
        assertEquals("DEAD", exhausted.getTask().getStatus());
        assertEquals(0, exhausted.getTask().getRetryCount());
        TaskEvent late = TaskEvent.report(FAILED, "task", "job", "execution", 1, 1L, "worker",
                now.plusMillis(10), null, "failed", "stack", true, null);
        var expired = apply(running.getTask(), running.getAttempt(), late);
        assertEquals("DEAD", expired.getTask().getStatus());
        assertNull(expired.getTask().getNextRetryAt());
    }

    @Test
    void terminalSnapshotRejectsEveryMutatingLocalAction() {
        var running = running(null);
        var completed = apply(running.getTask(), running.getAttempt(), report(SUCCESS,
                running.getTask(), "{}", null, null, false, null));
        for (TaskEvent.Type type : TaskEvent.Type.values()) {
            TaskTransitionResult outcome = apply(completed.getTask(), completed.getAttempt(),
                    TaskEvent.local(type, completed.getTask(), "worker", now, "late"));
            assertFalse(outcome.isApplied(), type.name());
            assertEquals(completed.getTask().getVersion(), outcome.getTask().getVersion());
        }
    }

    @Test
    void routingFailureConsumesBudgetWithoutPhysicalAttempt() {
        TaskData task = initial(null);
        var result = apply(task, null, TaskEvent.local(ROUTING_FAILED, task, null, now, "no worker"));
        assertTrue(result.isApplied());
        assertEquals("RETRY_WAIT", result.getTask().getStatus());
        assertEquals(1, result.getTask().getRetryCount());
        assertEquals(0, result.getTask().getCurrentAttemptNo());
        assertNull(result.getAttempt());
        assertEquals(now.plusMillis(10), result.getTask().getNextRetryAt());
    }

    @Test
    void staleSnapshotAndOldAttemptCannotMutateCurrentExecution() {
        TaskData task = initial(null);
        var dispatch = apply(task, null, TaskEvent.local(PREPARE_DISPATCH, task, "worker", now, null));
        assertTrue(dispatch.isApplied());
        assertFalse(apply(dispatch.getTask(), dispatch.getAttempt(),
                TaskEvent.local(ROUTING_FAILED, task, null, now, "stale")).isAccepted());
        assertFalse(apply(dispatch.getTask(), dispatch.getAttempt(), TaskEvent.report(STARTED,
                task.getId(), task.getJobId(), task.getExecutionId(), 0, Math.max(1, task.getLastFencingToken()), "worker", now,
                null, null, null, false, null)).isAccepted());
    }

    @Test
    void onlyMatchingTerminalFactsAreDuplicateAndHistoryRemainsImmutable() {
        var running = running(null);
        var completed = apply(running.getTask(), running.getAttempt(), report(SUCCESS, running.getTask(),
                "{\"a\":1,\"b\":2}", null, null, false, null));
        var duplicate = apply(completed.getTask(), completed.getAttempt(), report(SUCCESS, completed.getTask(),
                "{\"b\":2,\"a\":1}", null, null, false, null));
        assertEquals(TransitionDisposition.DUPLICATE, duplicate.getDisposition());
        assertSame(completed.getAttempt(), duplicate.getAttempt());
        assertFalse(apply(completed.getTask(), completed.getAttempt(), report(SUCCESS, completed.getTask(),
                "{}", null, null, false, null)).isAccepted());
        assertFalse(apply(completed.getTask(), completed.getAttempt(), report(FAILED, completed.getTask(),
                null, "conflict", null, true, null)).isAccepted());
    }

    @Test
    void unknownNeedsStartEvidenceAndConfirmedExitButCannotOverrideCancel() {
        var running = running(now.plusMillis(100));
        var unknown = apply(running.getTask(), running.getAttempt(), TaskEvent.local(CONNECTION_UNKNOWN,
                running.getTask(), "worker", now.plusMillis(1), "lost"));
        assertEquals(running.getAttempt().getFencingToken(), unknown.getAttempt().getFencingToken());
        assertEquals(running.getAttempt().getLeaseExpireAt(), unknown.getAttempt().getLeaseExpireAt());
        assertFalse(apply(unknown.getTask(), unknown.getAttempt(), report(STARTED, unknown.getTask(),
                null, null, null, false, null)).isAccepted());
        assertFalse(apply(unknown.getTask(), unknown.getAttempt(), report(FAILED, unknown.getTask(),
                null, "failed", null, false, null)).isAccepted());
        assertTrue(apply(unknown.getTask(), unknown.getAttempt(), report(FAILED, unknown.getTask(),
                null, "failed", null, true, null)).isApplied());
        var cancelling = apply(running.getTask(), running.getAttempt(), TaskEvent.local(REQUEST_TIMEOUT,
                running.getTask(), "worker", now.plusMillis(100), null));
        var stopUnknown = apply(cancelling.getTask(), cancelling.getAttempt(), TaskEvent.local(STOP_UNKNOWN,
                cancelling.getTask(), "worker", now.plusMillis(200), "no stop"));
        assertFalse(apply(stopUnknown.getTask(), stopUnknown.getAttempt(), report(SUCCESS,
                stopUnknown.getTask(), "{}", null, null, false, null)).isAccepted());
        assertFalse(apply(stopUnknown.getTask(), stopUnknown.getAttempt(), report(STOPPED,
                stopUnknown.getTask(), null, null, null, true, "USER")).isAccepted());
        var stopped = apply(stopUnknown.getTask(), stopUnknown.getAttempt(), report(STOPPED,
                stopUnknown.getTask(), null, null, null, true, "TIMEOUT"));
        assertTrue(stopped.isApplied());
        assertEquals("DEAD", stopped.getTask().getStatus());
        assertEquals(AttemptStatus.TIMED_OUT, stopped.getAttempt().getStatus());
        assertEquals(running.getAttempt().getFencingToken(), stopped.getAttempt().getFencingToken());
        assertEquals(running.getAttempt().getLeaseExpireAt(), stopped.getAttempt().getLeaseExpireAt());
        assertEquals(0, stopped.getTask().getRetryCount());
    }

    @Test
    void unknownWithoutStartCannotConvergeAndRetryReleasePreservesHistory() {
        TaskData task = initial(null);
        var dispatch = apply(task, null, TaskEvent.local(PREPARE_DISPATCH, task, "worker", now, null));
        var unknown = apply(dispatch.getTask(), dispatch.getAttempt(), TaskEvent.local(DISPATCH_UNKNOWN,
                dispatch.getTask(), "worker", now, "unknown"));
        assertFalse(apply(unknown.getTask(), unknown.getAttempt(), report(SUCCESS, unknown.getTask(),
                "{}", null, null, false, null)).isAccepted());
        var running = running(null);
        var failed = apply(running.getTask(), running.getAttempt(), report(FAILED, running.getTask(),
                null, "error", "stack", true, null));
        var ready = apply(failed.getTask(), failed.getAttempt(), TaskEvent.local(PREPARE_RETRY,
                failed.getTask(), "worker", now.plusMillis(10), null));
        assertEquals("DISPATCHING", ready.getTask().getStatus());
        assertEquals(2, ready.getTask().getCurrentAttemptNo());
        var duplicate = apply(ready.getTask(), ready.getAttempt(), report(FAILED, failed.getTask(),
                null, "error", "stack", true, null));
        assertEquals(TransitionDisposition.REJECTED, duplicate.getDisposition());
        assertEquals(ready.getTask().getVersion(), duplicate.getTask().getVersion());
    }

    @Test
    void manualRetryGivesOneOpportunityWithoutChangingBudgetOrPhysicalHistory() {
        var running = running(null);
        var dead = machine.transition(running.getTask(), running.getAttempt(), report(FAILED,
                running.getTask(), null, "failed", "stack", true, null),
                dev.asteria.storage.retry.RetryPolicy.fixed(0, 0), () -> 0.5);
        assertEquals("DEAD", dead.getTask().getStatus());
        Instant deadline = now.plusSeconds(5);
        var ready = machine.transition(dead.getTask(), dead.getAttempt(), TaskEvent.manualRetry(
                dead.getTask(), dead.getTask().getVersion(), now.plusMillis(1), "repair", null),
                dev.asteria.storage.retry.RetryPolicy.fixed(8, 10), () -> 0.5, true, deadline);
        assertEquals("READY", ready.getTask().getStatus());
        assertNull(ready.getTask().getDeadAt());
        assertEquals(dead.getTask().getRetryCount(), ready.getTask().getRetryCount());
        assertEquals(dead.getTask().getCurrentAttemptNo(), ready.getTask().getCurrentAttemptNo());
        assertSame(dead.getAttempt(), ready.getAttempt());
        assertEquals(deadline, ready.getTask().getTimeoutAt());
        assertFalse(apply(ready.getTask(), ready.getAttempt(), report(FAILED, dead.getTask(),
                null, "failed", "stack", true, null)).isAccepted());
        var failed = machine.transition(ready.getTask(), ready.getAttempt(), TaskEvent.local(
                ROUTING_FAILED, ready.getTask(), null, now.plusMillis(2), "no worker"),
                dev.asteria.storage.retry.RetryPolicy.fixed(8, 10), () -> {
                    fail("Manual failure cannot sample an automatic retry delay");
                    return 0;
                }, true, null);
        assertEquals("DEAD", failed.getTask().getStatus());
        assertNull(failed.getTask().getNextRetryAt());
        assertEquals(0, failed.getTask().getRetryCount());
        assertSame(dead.getAttempt(), failed.getAttempt());
    }

    @Test
    void manualRetryFactoryValidatesReasonOperatorAndVersion() {
        TaskData task = initial(null);
        assertThrows(IllegalArgumentException.class, () -> TaskEvent.manualRetry(task, -1, now, "reason", null));
        assertThrows(IllegalArgumentException.class, () -> TaskEvent.manualRetry(task, 0, now, " ", null));
        assertThrows(IllegalArgumentException.class, () -> TaskEvent.manualRetry(task, 0, now, "x".repeat(1025), null));
        assertThrows(IllegalArgumentException.class, () -> TaskEvent.manualRetry(task, 0, now, "reason", " "));
        assertThrows(IllegalArgumentException.class, () -> TaskEvent.manualRetry(task, 0, now, "reason", "x".repeat(129)));
        assertFalse(apply(task, null, TaskEvent.manualRetry(task, 0, now, "reason", null)).isApplied());
    }

    private TaskData initial(Instant timeout) {
        return new TaskData("task", "job", "execution", 0, null, null, "READY", null, null,
                null, now, null, null, 0, timeout, null, now, 0);
    }

    private TaskTransitionResult running(Instant timeout) {
        TaskData task = initial(timeout);
        var dispatch = apply(task, null, TaskEvent.local(PREPARE_DISPATCH, task, "worker", now, null));
        return apply(dispatch.getTask(), dispatch.getAttempt(), report(STARTED, dispatch.getTask(),
                null, null, null, false, null));
    }

    private TaskEvent report(TaskEvent.Type type, TaskData task, String result, String error,
                             String stack, boolean stopped, String reason) {
        return TaskEvent.report(type, task.getId(), task.getJobId(), task.getExecutionId(),
                task.getCurrentAttemptNo(), Math.max(1, task.getLastFencingToken()), "worker", now, result, error, stack, stopped, reason);
    }

    private TaskTransitionResult apply(TaskData task, TaskAttempt attempt, TaskEvent event) {
        return machine.transition(task, attempt, event,
                dev.asteria.storage.retry.RetryPolicy.fixed(2, 10), () -> 0.5);
    }
}
