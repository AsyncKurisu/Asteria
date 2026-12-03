package dev.asteria.storage;

import dev.asteria.storage.retry.RetryPolicy;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static dev.asteria.storage.TaskEvent.Type.*;
import static org.junit.jupiter.api.Assertions.*;

class AttemptFencingStateMachineTest {
    private final Instant now = Instant.parse("2026-10-30T00:00:00Z");
    private final TaskStateMachine machine = new TaskStateMachine();

    @Test
    void sameAttemptWithWrongTokenCannotApplyAnyWorkerEventDuringValidLease() {
        for (TaskEvent.Type type : List.of(STARTED, SUCCESS, FAILED, STOPPED)) {
            String status = type == STARTED ? "DISPATCHED" : type == STOPPED ? "CANCEL_REQUESTED" : "RUNNING";
            var current = fixture(status, 1, 7);
            var rejected = apply(current, report(type, 1, 6, now));
            assertEquals(TransitionDisposition.REJECTED, rejected.getDisposition());
            assertEquals("STALE_ATTEMPT", rejected.getRejectionCode());
            assertSame(current.getTask(), rejected.getTask());
            assertSame(current.getAttempt(), rejected.getAttempt());
        }
    }

    @Test
    void staleAndFutureAttemptNumbersAreRejectedWithExplicitCode() {
        var current = fixture("RUNNING", 2, 9);
        for (int number : List.of(1, 3)) {
            assertEquals("STALE_ATTEMPT", apply(current, report(SUCCESS, number, 9, now)).getRejectionCode());
        }
        assertThrows(IllegalArgumentException.class, () -> report(SUCCESS, 2, 0, now));
    }

    @Test
    void onlyCurrentTokenCanConfirmTerminalFactsAndExpirationHasDistinctReason() {
        var current = fixture("RUNNING", 1, 7);
        var success = apply(current, report(SUCCESS, 1, 7, now));
        assertTrue(success.isApplied());
        assertEquals(TransitionDisposition.DUPLICATE, apply(success, report(SUCCESS, 1, 7, now.plusSeconds(60))).getDisposition());
        assertEquals("STALE_ATTEMPT", apply(success, report(SUCCESS, 1, 6, now)).getRejectionCode());
        assertEquals("LEASE_EXPIRED", apply(current, report(SUCCESS, 1, 7, now.plusSeconds(30))).getRejectionCode());
    }

    @Test
    void revokedTokenCannotWriteInGapBeforeNextAttemptOrDuringManualReady() {
        var current = fixture("RUNNING", 1, 7);
        var lost = apply(current, TaskEvent.leaseExpired(current.getTask(), current.getAttempt(), now.plusSeconds(30)));
        assertTrue(lost.isApplied());
        assertEquals(8, lost.getTask().getLastFencingToken());
        assertEquals("STALE_ATTEMPT", apply(lost, report(SUCCESS, 1, 7, now.plusSeconds(30))).getRejectionCode());
        var dead = machine.transition(current.getTask(), current.getAttempt(), report(FAILED, 1, 7, now),
                RetryPolicy.fixed(0, 0), () -> 0.5);
        var reopened = machine.transition(dead.getTask(), dead.getAttempt(), TaskEvent.manualRetry(dead.getTask(),
                dead.getTask().getVersion(), now, "repair", null), RetryPolicy.fixed(0, 0), () -> 0.5, true, null);
        assertEquals("READY", reopened.getTask().getStatus());
        assertEquals("STALE_ATTEMPT", apply(reopened, report(FAILED, 1, 7, now)).getRejectionCode());
    }

    private TaskTransitionResult fixture(String status, int number, long token) {
        Instant cancel = status.equals("CANCEL_REQUESTED") ? now : null;
        TaskData task = new TaskData("task", "job", "execution", number, "worker", null, status, null, null, null,
                now, now, null, 0, null, cancel, now, 3, null, null, token);
        TaskAttempt attempt = new TaskAttempt("attempt", "task", number, "worker", AttemptStatus.valueOf(status),
                now, status.equals("DISPATCHED") ? null : now, null, null, null, null, null, cancel, now, now,
                token, now.plusSeconds(30));
        return new TaskTransitionResult(TransitionDisposition.APPLIED, task, attempt, "fixture");
    }

    private TaskEvent report(TaskEvent.Type type, int number, long token, Instant time) {
        return TaskEvent.report(type, "task", "job", "execution", number, token, "worker", time,
                type == SUCCESS ? "{}" : null, type == FAILED ? "failure" : null, null, true, "TIMEOUT");
    }

    private TaskTransitionResult apply(TaskTransitionResult current, TaskEvent event) {
        return machine.transition(current.getTask(), current.getAttempt(), event, RetryPolicy.fixed(1, 0), () -> 0.5);
    }
}
