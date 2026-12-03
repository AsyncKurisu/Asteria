package dev.asteria.storage;

import java.time.Instant;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.DoubleSupplier;

import dev.asteria.storage.retry.RetryPolicy;
import dev.asteria.storage.retry.RetryDelayCalculator;

/** Pure logical Task lifecycle decisions; persistence belongs to JdbcTaskStore. */
public final class TaskStateMachine {
    private final AttemptStateMachine attempts = new AttemptStateMachine();
    private final RetryDelayCalculator delays = new RetryDelayCalculator();

    /** The initial state is shared by both ordinary and DAG-node Task creation. */
    public String initialState() {
        return "READY";
    }

    /** Validates identity and state, then computes one atomic Task/Attempt transition. */
    public TaskTransitionResult transition(TaskData task, TaskAttempt attempt, TaskEvent event,
                                            RetryPolicy policy, DoubleSupplier jitter) {
        return transition(task, attempt, event, policy, jitter, false, null);
    }

    /** Manual execution never replenishes the automatic budget; deadline is derived from frozen config. */
    public TaskTransitionResult transition(TaskData task, TaskAttempt attempt, TaskEvent event,
                                            RetryPolicy policy, DoubleSupplier jitter, boolean manualExecution,
                                            Instant manualDeadline) {
        return transition(task, attempt, event, policy, jitter, manualExecution, manualDeadline,
                event.getNow(), Duration.ofSeconds(30));
    }

    /** Allocation inputs come from database time in production; existing lifecycle time rules are unchanged. */
    public TaskTransitionResult transition(TaskData task, TaskAttempt attempt, TaskEvent event,
                                            RetryPolicy policy, DoubleSupplier jitter, boolean manualExecution,
                                            Instant manualDeadline, Instant leaseGrantedAt, Duration leaseDuration) {
        boolean local = event.getExpectedVersion() != null;
        if (task == null || !task.getId().equals(event.getTaskId())
                || !task.getJobId().equals(event.getJobId())
                || !task.getExecutionId().equals(event.getExecutionId())
                || task.getCurrentAttemptNo() != event.getAttemptNo()) {
            return rejected(task, attempt, "Execution identity is not current", local ? null : "STALE_ATTEMPT");
        }
        if (local && task.getVersion() != event.getExpectedVersion()) {
            return rejected(task, attempt, "Task snapshot is stale");
        }
        if (!local && (event.getAttemptNo() <= 0 || attempt == null
                || !attempt.getTaskId().equals(task.getId())
                || attempt.getAttemptNo() != event.getAttemptNo()
                || !attempt.getWorkerId().equals(event.getWorkerId()))) {
            return rejected(task, attempt, "Physical report identity or Worker mismatch");
        }
        if (!local && (event.getFencingToken() == null
                || !Objects.equals(event.getFencingToken(), attempt.getFencingToken())
                || event.getFencingToken() != task.getLastFencingToken())) {
            return rejected(task, attempt, "Attempt authorization has been superseded", "STALE_ATTEMPT");
        }
        if (requiresLocal(event.getType()) && !local) {
            return rejected(task, attempt, "Queued action requires its original Task version");
        }
        if (requiresReport(event.getType()) && local) {
            return rejected(task, attempt, "Physical callback requires execution identity");
        }
        if (attempt != null && (attempt.getAttemptNo() != task.getCurrentAttemptNo()
                || !attempt.getTaskId().equals(task.getId()))) {
            return rejected(task, attempt, "Current attempt snapshot mismatch");
        }
        if (local && requiresAttemptWorker(event.getType())
                && (attempt == null || !Objects.equals(event.getWorkerId(), attempt.getWorkerId()))) {
            return rejected(task, attempt, "Control event requires the captured attempt Worker");
        }
        if (local && event.getType() != TaskEvent.Type.PREPARE_DISPATCH
                && event.getType() != TaskEvent.Type.PREPARE_RETRY && event.getWorkerId() != null
                && attempt != null && !event.getWorkerId().equals(attempt.getWorkerId())) {
            return rejected(task, attempt, "Queued action Worker mismatch");
        }
        String state = task.getStatus();
        Instant now = event.getNow();
        if (event.getType() == TaskEvent.Type.LEASE_EXPIRED && (attempt == null
                || !Objects.equals(attempt.getFencingToken(), task.getLastFencingToken()))) {
            return rejected(task, attempt, "Recovery grant is not the current authorization");
        }
        if (attempt != null && !attempt.getStatus().isTerminal() && attempt.getLeaseExpireAt() != null
                && leaseGuarded(event.getType()) && !leaseGrantedAt.isBefore(attempt.getLeaseExpireAt())) {
            return rejected(task, attempt, "Execution lease expired; awaiting ownership revocation", "LEASE_EXPIRED");
        }
        switch (event.getType()) {
            case MANUAL_RETRY:
                if (!"DEAD".equals(state) || !previousFinished(task, attempt)
                        || event.getManualReason() == null) {
                    return rejected(task, attempt, "Manual retry requires a confirmed DEAD Task and reason");
                }
                return applied(new TaskData(task.getId(), task.getJobId(), task.getExecutionId(),
                        task.getCurrentAttemptNo(), null, task.getTargetWorkerId(), "READY", null,
                        null, null, task.getCreatedTime(), null, null, task.getRetryCount(), manualDeadline,
                        null, now, Math.addExact(task.getVersion(), 1), null, null, task.getLastFencingToken()), attempt);
            case PREPARE_DISPATCH:
            case PREPARE_RETRY:
                String worker = event.getWorkerId();
                if (worker == null || worker.isBlank() || worker.length() > 128) {
                    throw new IllegalArgumentException("Worker ID must contain 1..128 characters");
                }
                boolean eligibleState = event.getType() == TaskEvent.Type.PREPARE_RETRY
                        ? retryDue(task, now) : "READY".equals(state);
                if (!eligibleState || expired(task, now) || !previousFinished(task, attempt)
                        || (task.getTargetWorkerId() != null && !task.getTargetWorkerId().equals(worker))) {
                    return rejected(task, attempt, "Task is not eligible for dispatch");
                }
                TaskAttempt created;
                try {
                    created = attempts.prepare(task, worker, leaseGrantedAt, event.getPreparedAttemptId(), leaseDuration);
                } catch (ArithmeticException overflow) {
                    return applied(copy(task, "DEAD", task.getWorkerId(), task.getCurrentAttemptNo(), null,
                            "Attempt allocation counter or lease timestamp exhausted", null, task.getStartedTime(), now,
                            task.getRetryCount(), null, null, now), attempt);
                }
                return applied(copy(task, "DISPATCHING", worker, created.getAttemptNo(), null, null,
                        null, null, null, task.getRetryCount(), null, null, now, created.getFencingToken()), created);
            case ROUTING_FAILED:
                if ((!"READY".equals(state) && !retryDue(task, now)) || !previousFinished(task, attempt)) {
                    return rejected(task, attempt, "Routing failure requires READY or a due unassigned retry");
                }
                return failed(task, attempt, null, event.getError(), event.getStack(), now,
                        policy, jitter, manualExecution);
            case EXPIRE_UNASSIGNED:
                if (!List.of("READY", "RETRY_WAIT").contains(state) || !expired(task, now)) {
                    return rejected(task, attempt, "Unassigned Task deadline has not elapsed");
                }
                return applied(copy(task, "DEAD", task.getWorkerId(), task.getCurrentAttemptNo(), null,
                        "Task timeout elapsed before execution", null, task.getStartedTime(), now,
                        task.getRetryCount(), null, null, now), attempt);
            case REQUEST_TIMEOUT:
                if (!expired(task, now)) {
                    return rejected(task, attempt, "Task deadline has not elapsed");
                }
                break;
            default:
                break;
        }
        if (attempt == null || task.getCurrentAttemptNo() <= 0) {
            return rejected(task, attempt, "No physical attempt exists");
        }
        if ("READY".equals(state)) {
            return rejected(task, attempt, "An unassigned logical Task cannot accept a previous attempt report",
                    local ? null : "STALE_ATTEMPT");
        }
        // Historical terminal facts can be confirmed while the logical Task awaits its next retry.
        var decision = attempts.transition(attempt, event);
        if (decision.getDisposition() != TransitionDisposition.APPLIED) {
            return new TaskTransitionResult(decision.getDisposition(), task, attempt, decision.getMessage());
        }
        if (!state.equals(attempt.getStatus().name())) {
            return rejected(task, attempt, "Task and active attempt states diverge");
        }
        TaskAttempt next = decision.getAttempt();
        if (next.getStatus() == AttemptStatus.LOST) {
            long token = task.getLastFencingToken();
            if (token == Long.MAX_VALUE) {
                return applied(copy(task, "DEAD", task.getWorkerId(), task.getCurrentAttemptNo(), null,
                        "Execution lease expired; fencing token exhausted", next.getErrorStackTrace(),
                        task.getStartedTime(), now, task.getRetryCount(), null, null, now), next);
            }
            TaskTransitionResult failed = failed(task, next, null, next.getErrorMessage(), next.getErrorStackTrace(),
                    now, policy, jitter, manualExecution);
            TaskData logical = failed.getTask();
            // One version change covers both revocation and the logical retry decision.
            return applied(new TaskData(logical.getId(), logical.getJobId(), logical.getExecutionId(),
                    logical.getCurrentAttemptNo(), logical.getWorkerId(), logical.getTargetWorkerId(),
                    logical.getStatus(), logical.getResult(), logical.getErrorMessage(), logical.getErrorStackTrace(),
                    logical.getCreatedTime(), logical.getStartedTime(), logical.getFinishedTime(), logical.getRetryCount(),
                    logical.getTimeoutAt(), logical.getCancelRequestedAt(), logical.getUpdatedTime(), logical.getVersion(),
                    logical.getNextRetryAt(), logical.getDeadAt(), token + 1), next);
        }
        if (next.getStatus() == AttemptStatus.FAILED) {
            return failed(task, next, next.getResult(), next.getErrorMessage(), next.getErrorStackTrace(),
                    now, policy, jitter, manualExecution);
        }
        if (next.getStatus() == AttemptStatus.TIMED_OUT) {
            return applied(copy(task, "DEAD", task.getWorkerId(), task.getCurrentAttemptNo(), null,
                    next.getErrorMessage(), next.getErrorStackTrace(), next.getStartedTime(), now,
                    task.getRetryCount(), null, null, now), next);
        }
        return applied(copy(task, next.getStatus().name(), next.getWorkerId(), task.getCurrentAttemptNo(),
                next.getResult(), next.getErrorMessage(), next.getErrorStackTrace(), next.getStartedTime(),
                next.getFinishedTime(), task.getRetryCount(), null, next.getCancelRequestedAt(), now), next);
    }

    private TaskTransitionResult failed(TaskData task, TaskAttempt attempt, String result, String error,
                                         String stack, Instant now, RetryPolicy policy, DoubleSupplier jitter,
                                         boolean manualExecution) {
        boolean retry = !manualExecution && task.getRetryCount() < policy.getMaxRetry() && !expired(task, now);
        Instant retryAt = null;
        if (retry) {
            double sample = policy.getJitterRatio() == 0 ? 0.5 : jitter.getAsDouble();
            long delay = delays.delayMillis(policy, task.getRetryCount(), sample);
            retryAt = RetryDelayCalculator.nextRetryAt(now, delay);
        }
        return applied(copy(task, retry ? "RETRY_WAIT" : "DEAD", task.getWorkerId(),
                task.getCurrentAttemptNo(), result, error, stack, task.getStartedTime(), retry ? null : now,
                retry ? Math.addExact(task.getRetryCount(), 1) : task.getRetryCount(),
                retryAt, null, now), attempt);
    }

    private boolean retryDue(TaskData task, Instant now) {
        return "RETRY_WAIT".equals(task.getStatus()) && task.getNextRetryAt() != null
                && !task.getNextRetryAt().isAfter(now);
    }

    private boolean previousFinished(TaskData task, TaskAttempt attempt) {
        return task.getCurrentAttemptNo() == 0 ? attempt == null
                : attempt != null && attempt.getStatus().isTerminal();
    }

    private boolean requiresLocal(TaskEvent.Type type) {
        return switch (type) {
            case MANUAL_RETRY, PREPARE_DISPATCH, PREPARE_RETRY, DISPATCH_ACK, DISPATCH_REJECTED, DISPATCH_NOT_SENT,
                    ROUTING_FAILED, REQUEST_TIMEOUT, DISPATCH_UNKNOWN, CONNECTION_UNKNOWN, STOP_UNKNOWN, RESTART_UNKNOWN,
                    EXPIRE_UNASSIGNED, LEASE_EXPIRED -> true;
            default -> false;
        };
    }

    private boolean requiresReport(TaskEvent.Type type) {
        return switch (type) {
            case STARTED, SUCCESS, FAILED, STOPPED -> true;
            default -> false;
        };
    }

    private boolean requiresAttemptWorker(TaskEvent.Type type) {
        return switch (type) {
            case DISPATCH_ACK, DISPATCH_REJECTED, DISPATCH_NOT_SENT, REQUEST_TIMEOUT, DISPATCH_UNKNOWN,
                    CONNECTION_UNKNOWN, STOP_UNKNOWN, RESTART_UNKNOWN, LEASE_EXPIRED -> true;
            default -> false;
        };
    }

    private boolean expired(TaskData task, Instant now) {
        return task.getTimeoutAt() != null && !task.getTimeoutAt().isAfter(now);
    }

    private boolean leaseGuarded(TaskEvent.Type type) {
        return switch (type) {
            case STARTED, SUCCESS, FAILED, STOPPED, DISPATCH_ACK -> true;
            default -> false;
        };
    }

    private TaskData copy(TaskData task, String state, String worker, int number, String result,
                          String error, String stack, Instant started, Instant finished, int retries,
                          Instant retryAt, Instant cancelAt, Instant now) {
        return copy(task, state, worker, number, result, error, stack, started, finished, retries,
                retryAt, cancelAt, now, task.getLastFencingToken());
    }

    private TaskData copy(TaskData task, String state, String worker, int number, String result,
                          String error, String stack, Instant started, Instant finished, int retries,
                          Instant retryAt, Instant cancelAt, Instant now, long lastFencingToken) {
        return new TaskData(task.getId(), task.getJobId(), task.getExecutionId(), number, worker,
                task.getTargetWorkerId(), state, result, error, stack, task.getCreatedTime(), started,
                finished, retries, task.getTimeoutAt(), cancelAt, now, Math.addExact(task.getVersion(), 1),
                retryAt, "DEAD".equals(state) ? now : null, lastFencingToken);
    }

    private TaskTransitionResult applied(TaskData task, TaskAttempt attempt) {
        return new TaskTransitionResult(TransitionDisposition.APPLIED, task, attempt, "Applied");
    }

    private TaskTransitionResult rejected(TaskData task, TaskAttempt attempt, String message) {
        return new TaskTransitionResult(TransitionDisposition.REJECTED, task, attempt, message);
    }

    private TaskTransitionResult rejected(TaskData task, TaskAttempt attempt, String message, String rejectionCode) {
        return new TaskTransitionResult(TransitionDisposition.REJECTED, task, attempt, message, rejectionCode);
    }
}
