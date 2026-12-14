package dev.asteria.storage;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;

import java.time.Instant;
import java.time.Duration;
import java.util.Objects;

/** Pure physical-attempt decisions. Confirmed terminal snapshots are immutable. */
public final class AttemptStateMachine {
    /** Creates the next physical identity only after a Worker has been selected. */
    public TaskAttempt prepare(TaskData task, String workerId, Instant now, String attemptId) {
        return prepare(task, workerId, now, attemptId, Duration.ofSeconds(30));
    }

    /** Computes allocation metadata from an explicit grant time supplied by the owning transaction. */
    public TaskAttempt prepare(TaskData task, String workerId, Instant now, String attemptId, Duration leaseDuration) {
        int number = Math.addExact(task.getCurrentAttemptNo(), 1);
        long token = Math.addExact(task.getLastFencingToken(), 1);
        long millis = leaseDuration.toMillis();
        if (millis < 1) {
            throw new IllegalArgumentException("Lease duration must contain at least one millisecond");
        }
        Instant expireAt = Instant.ofEpochMilli(Math.addExact(now.toEpochMilli(), millis));
        return new TaskAttempt(attemptId, task.getId(), number, workerId, AttemptStatus.DISPATCHING,
                now, null, null, null, null, null, null, null, now, now, token, expireAt);
    }

    /** Evaluates an identity-validated event without persistence or clock access. */
    public Decision transition(TaskAttempt current, TaskEvent event) {
        if (current == null) {
            return rejected(null, "Current attempt missing");
        }
        if (current.getStatus().isTerminal()) {
            return terminalDuplicate(current, event);
        }
        AttemptStatus previous = current.getStatus();
        AttemptStatus next;
        Instant started = current.getStartedTime();
        Instant cancel = current.getCancelRequestedAt();
        String result = current.getResult();
        String error = event.getError();
        String stack = event.getStack();
        String code = null;
        switch (event.getType()) {
            case LEASE_EXPIRED:
                TaskAttempt observed = event.getLeaseSnapshot();
                if (observed == null || !current.getId().equals(observed.getId())
                        || current.getStatus() != observed.getStatus()
                        || !Objects.equals(current.getFencingToken(), observed.getFencingToken())
                        || !Objects.equals(current.getLeaseExpireAt(), observed.getLeaseExpireAt())
                        || current.getLeaseRenewSeq() != observed.getLeaseRenewSeq()
                        || current.getFencingToken() == null || current.getLeaseExpireAt() == null
                        || event.getNow().isBefore(current.getLeaseExpireAt())) {
                    return rejected(current, "Observed lease is stale, missing or still valid");
                }
                next = AttemptStatus.LOST;
                result = null;
                code = "LEASE_EXPIRED";
                error = "Execution lease expired; physical execution may still be running";
                stack = current.getErrorStackTrace();
                break;
            case DISPATCH_ACK:
                if (previous == AttemptStatus.DISPATCHED || previous == AttemptStatus.RUNNING) {
                    return duplicate(current);
                }
                if (previous != AttemptStatus.DISPATCHING) {
                    return rejected(current, "ACK cannot advance this attempt");
                }
                next = AttemptStatus.DISPATCHED;
                error = current.getErrorMessage();
                stack = current.getErrorStackTrace();
                code = current.getErrorCode();
                break;
            case STARTED:
                if (previous == AttemptStatus.RUNNING) {
                    return duplicate(current);
                }
                if (previous != AttemptStatus.DISPATCHING && previous != AttemptStatus.DISPATCHED) {
                    return rejected(current, "STARTED requires a dispatched attempt");
                }
                next = AttemptStatus.RUNNING;
                started = event.getNow();
                error = null;
                stack = null;
                break;
            case SUCCESS:
            case FAILED:
                if (cancel != null || (previous != AttemptStatus.RUNNING
                        && !(previous == AttemptStatus.UNKNOWN && started != null))) {
                    return rejected(current, "Result lacks start evidence or cancellation already committed");
                }
                if (event.getType() == TaskEvent.Type.FAILED && !event.isExecutionStopped()) {
                    return rejected(current, "Failure does not confirm execution exit");
                }
                next = event.getType() == TaskEvent.Type.SUCCESS ? AttemptStatus.SUCCESS : AttemptStatus.FAILED;
                result = event.getResult();
                code = next == AttemptStatus.FAILED ? "EXECUTOR_FAILED" : null;
                break;
            case DISPATCH_REJECTED:
                if (previous != AttemptStatus.DISPATCHING && previous != AttemptStatus.DISPATCHED) {
                    return rejected(current, "Dispatch rejection cannot overwrite a started attempt");
                }
                next = AttemptStatus.FAILED;
                result = null;
                code = "DISPATCH_REJECTED";
                break;
            case WORKER_CAPACITY_REJECTED:
                if (previous != AttemptStatus.DISPATCHING || started != null || cancel != null) {
                    return rejected(current, "Capacity rejection requires a dispatch without start or acceptance evidence");
                }
                next = AttemptStatus.FAILED;
                result = null;
                code = "REJECTED_BEFORE_START";
                break;
            case DISPATCH_NOT_SENT:
                if (previous != AttemptStatus.DISPATCHING) {
                    return rejected(current, "Unsent proof only applies before any send or acceptance");
                }
                next = AttemptStatus.FAILED;
                result = null;
                code = "DISPATCH_NOT_SENT";
                break;
            case REQUEST_TIMEOUT:
                if (previous != AttemptStatus.DISPATCHING && previous != AttemptStatus.DISPATCHED
                        && previous != AttemptStatus.RUNNING) {
                    return rejected(current, "Timeout request requires an active known attempt");
                }
                next = AttemptStatus.CANCEL_REQUESTED;
                cancel = event.getNow();
                error = "Task execution timed out";
                stack = null;
                code = "TIMEOUT";
                break;
            case STOPPED:
                if (cancel == null || (previous != AttemptStatus.CANCEL_REQUESTED && previous != AttemptStatus.UNKNOWN)
                        || !event.isExecutionStopped() || !timeoutReason(event.getStopReason())) {
                    return rejected(current, "STOPPED requires committed timeout intent and actual exit evidence");
                }
                next = AttemptStatus.TIMED_OUT;
                result = null;
                code = "TIMEOUT";
                error = terminalError(event);
                break;
            case DISPATCH_UNKNOWN:
                if (previous != AttemptStatus.DISPATCHING && previous != AttemptStatus.DISPATCHED
                        && previous != AttemptStatus.CANCEL_REQUESTED) {
                    return rejected(current, "Dispatch uncertainty cannot overwrite confirmed start");
                }
                next = AttemptStatus.UNKNOWN;
                code = "DISPATCH_UNKNOWN";
                stack = current.getErrorStackTrace();
                break;
            case STOP_UNKNOWN:
                if (previous != AttemptStatus.CANCEL_REQUESTED) {
                    return rejected(current, "Stop uncertainty requires cancellation");
                }
                next = AttemptStatus.UNKNOWN;
                code = "STOP_UNCONFIRMED";
                stack = current.getErrorStackTrace();
                break;
            case CONNECTION_UNKNOWN:
            case RESTART_UNKNOWN:
                if (previous == AttemptStatus.UNKNOWN) {
                    return duplicate(current);
                }
                next = AttemptStatus.UNKNOWN;
                code = "CONNECTION_LOST";
                stack = current.getErrorStackTrace();
                break;
            default:
                return rejected(current, "Event does not change an existing physical attempt");
        }
        TaskAttempt updated = new TaskAttempt(current.getId(), current.getTaskId(), current.getAttemptNo(),
                current.getWorkerId(), next, current.getDispatchedTime(), started,
                next.isTerminal() ? event.getNow() : null, result, code, error, stack, cancel,
                current.getCreatedTime(), event.getNow(), current.getFencingToken(), current.getLeaseExpireAt(),
                current.getLeaseRenewSeq(), current.getAuthorizingBucketEpoch());
        return new Decision(TransitionDisposition.APPLIED, updated, "Applied");
    }

    private Decision terminalDuplicate(TaskAttempt current, TaskEvent event) {
        boolean sameType = switch (event.getType()) {
            case SUCCESS -> current.getStatus() == AttemptStatus.SUCCESS;
            case FAILED -> current.getStatus() == AttemptStatus.FAILED
                    && "EXECUTOR_FAILED".equals(current.getErrorCode()) && event.isExecutionStopped();
            case DISPATCH_REJECTED -> current.getStatus() == AttemptStatus.FAILED
                    && "DISPATCH_REJECTED".equals(current.getErrorCode());
            case DISPATCH_NOT_SENT -> current.getStatus() == AttemptStatus.FAILED
                    && "DISPATCH_NOT_SENT".equals(current.getErrorCode());
            case STOPPED -> current.getStatus() == AttemptStatus.TIMED_OUT
                    && event.isExecutionStopped() && timeoutReason(event.getStopReason());
            default -> false;
        };
        if (sameType && sameJson(current.getResult(), event.getResult())
                && Objects.equals(current.getErrorMessage(), terminalError(event))
                && Objects.equals(current.getErrorStackTrace(), event.getStack())) {
            return duplicate(current);
        }
        return rejected(current, "Confirmed attempt facts are immutable");
    }

    private boolean timeoutReason(String reason) {
        return "TIMEOUT".equals(reason) || "QUEUE_TIMEOUT".equals(reason);
    }

    private String terminalError(TaskEvent event) {
        if (event.getType() == TaskEvent.Type.STOPPED && event.getError() == null) {
            return "Task execution stopped after timeout cancellation";
        }
        return event.getError();
    }

    private boolean sameJson(String left, String right) {
        if (left == null || right == null) {
            return Objects.equals(left, right);
        }
        try {
            return Json.read(left, JsonNode.class).equals(Json.read(right, JsonNode.class));
        } catch (RuntimeException invalidJson) {
            return false;
        }
    }

    private Decision duplicate(TaskAttempt attempt) {
        return new Decision(TransitionDisposition.DUPLICATE, attempt, "Already recorded");
    }

    private Decision rejected(TaskAttempt attempt, String message) {
        return new Decision(TransitionDisposition.REJECTED, attempt, message);
    }

    public static final class Decision {
        private final TransitionDisposition disposition;
        private final TaskAttempt attempt;
        private final String message;

        private Decision(TransitionDisposition disposition, TaskAttempt attempt, String message) {
            this.disposition = disposition;
            this.attempt = attempt;
            this.message = message;
        }

        public TransitionDisposition getDisposition() {
            return disposition;
        }

        public TaskAttempt getAttempt() {
            return attempt;
        }

        public String getMessage() {
            return message;
        }
    }
}
