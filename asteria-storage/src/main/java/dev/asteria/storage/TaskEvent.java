package dev.asteria.storage;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** An immutable lifecycle fact bound to the execution identity captured by its caller. */
public final class TaskEvent {
    public enum Type {
        MANUAL_RETRY, PREPARE_DISPATCH, PREPARE_RETRY, DISPATCH_ACK, STARTED, SUCCESS, FAILED, DISPATCH_REJECTED,
        DISPATCH_NOT_SENT,
        ROUTING_FAILED, REQUEST_TIMEOUT, STOPPED, DISPATCH_UNKNOWN, CONNECTION_UNKNOWN,
        STOP_UNKNOWN, RESTART_UNKNOWN, EXPIRE_UNASSIGNED, LEASE_EXPIRED,
        CAPACITY_DELAY, WORKER_CAPACITY_REJECTED, DELAY_DUE, CANCEL_DELAYED
    }

    private final Type type;
    private final String taskId;
    private final String jobId;
    private final String executionId;
    private final int attemptNo;
    private final Long expectedVersion;
    private final String workerId;
    private final Instant now;
    private final String result;
    private final String error;
    private final String stack;
    private final boolean executionStopped;
    private final String stopReason;
    private final String preparedAttemptId;
    private final String manualReason;
    private final String operator;
    private final TaskAttempt leaseSnapshot;
    private final Long fencingToken;
    private final BucketWriteScope scope;
    private final DelayReason delayReason;
    private final long delayMillis;

    private TaskEvent(Type type, String taskId, String jobId, String executionId, int attemptNo,
                      Long expectedVersion, String workerId, Instant now, String result, String error,
                      String stack, boolean executionStopped, String stopReason) {
        this(type, taskId, jobId, executionId, attemptNo, expectedVersion, workerId, now, result,
                error, stack, executionStopped, stopReason, null, null);
    }

    private TaskEvent(Type type, String taskId, String jobId, String executionId, int attemptNo,
                      Long expectedVersion, String workerId, Instant now, String result, String error,
                      String stack, boolean executionStopped, String stopReason, String manualReason,
                      String operator) {
        this.manualReason = manualReason;
        this.operator = operator;
        this.leaseSnapshot = null;
        this.fencingToken = null;
        this.scope = null;
        this.delayReason = null;
        this.delayMillis = 0;
        this.type = Objects.requireNonNull(type);
        this.taskId = Objects.requireNonNull(taskId);
        this.jobId = Objects.requireNonNull(jobId);
        this.executionId = Objects.requireNonNull(executionId);
        this.attemptNo = attemptNo;
        this.expectedVersion = expectedVersion;
        this.workerId = workerId;
        this.now = Objects.requireNonNull(now);
        this.result = result;
        this.error = error;
        this.stack = stack;
        this.executionStopped = executionStopped;
        this.stopReason = stopReason;
        this.preparedAttemptId = type == Type.PREPARE_DISPATCH || type == Type.PREPARE_RETRY
                ? UUID.randomUUID().toString() : null;
    }

    private TaskEvent(TaskEvent original, Instant now, TaskAttempt leaseSnapshot) {
        this(original, now, leaseSnapshot, original.fencingToken);
    }

    private TaskEvent(TaskEvent original, Instant now, TaskAttempt leaseSnapshot, Long fencingToken) {
        this(original, now, leaseSnapshot, fencingToken, original.scope, original.delayReason, original.delayMillis);
    }

    private TaskEvent(TaskEvent original, Instant now, TaskAttempt leaseSnapshot, Long fencingToken,
                      BucketWriteScope scope, DelayReason delayReason, long delayMillis) {
        this.type = original.type;
        this.taskId = original.taskId;
        this.jobId = original.jobId;
        this.executionId = original.executionId;
        this.attemptNo = original.attemptNo;
        this.expectedVersion = original.expectedVersion;
        this.workerId = original.workerId;
        this.now = Objects.requireNonNull(now);
        this.result = original.result;
        this.error = original.error;
        this.stack = original.stack;
        this.executionStopped = original.executionStopped;
        this.stopReason = original.stopReason;
        this.preparedAttemptId = original.preparedAttemptId;
        this.manualReason = original.manualReason;
        this.operator = original.operator;
        this.leaseSnapshot = leaseSnapshot;
        this.fencingToken = fencingToken;
        this.scope = scope;
        this.delayReason = delayReason;
        this.delayMillis = delayMillis;
    }

    private TaskEvent(TaskEvent original, BucketWriteScope scope) {
        this(original, original.now, original.leaseSnapshot, original.fencingToken,
                Objects.requireNonNull(scope, "Bucket scope required"), original.delayReason, original.delayMillis);
    }

    /** Captures the authorization that admitted this event. */
    public TaskEvent withScope(BucketWriteScope scope) {
        if (this.scope != null && !this.scope.sameGrant(scope)) {
            throw new IllegalStateException("A captured Bucket grant cannot be replaced");
        }
        return new TaskEvent(this, scope);
    }

    public BucketWriteScope getScope() {
        return scope;
    }

    /** Carries one sampled capacity delay. The store sets its effective time under the Bucket and Task locks. */
    public static TaskEvent capacityDelay(TaskData snapshot, DelayReason reason, Duration wait) {
        return withDelay(local(Type.CAPACITY_DELAY, snapshot, null, Instant.EPOCH, null), reason, wait);
    }

    /** Captures the current dispatch that received an authenticated Worker queue rejection. */
    public static TaskEvent workerCapacityRejected(TaskData snapshot, Duration delay) {
        return withDelay(local(Type.WORKER_CAPACITY_REJECTED, snapshot, snapshot.getWorkerId(), Instant.EPOCH,
                "Worker execution queue is full"), DelayReason.WORKER_QUEUE_FULL, delay);
    }

    private static TaskEvent withDelay(TaskEvent captured, DelayReason reason, Duration wait) {
        Objects.requireNonNull(reason, "Delay reason required");
        long millis;
        try {
            millis = Objects.requireNonNull(wait, "Dispatch delay required").toMillis();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Dispatch delay exceeds millisecond range", overflow);
        }
        if (millis < 1) {
            throw new IllegalArgumentException("Dispatch delay must be at least one millisecond");
        }
        return new TaskEvent(captured, captured.now, null, captured.fencingToken, captured.scope, reason, millis);
    }

    DelayReason getDelayReason() {
        return delayReason;
    }

    long getDelayMillis() {
        return delayMillis;
    }

    /** Captures the precise grant observed by the recovery scan; never accepted as a Worker report. */
    public static TaskEvent leaseExpired(TaskData task, TaskAttempt attempt, Instant observedAt) {
        Objects.requireNonNull(attempt, "Attempt snapshot required");
        TaskEvent local = local(Type.LEASE_EXPIRED, task, attempt.getWorkerId(), observedAt, "Execution lease expired");
        return new TaskEvent(local, observedAt, attempt);
    }

    /** Captures Task and Attempt identity from a single joined recovery snapshot. */
    static TaskEvent leaseExpired(String jobId, String executionId, long version, TaskAttempt attempt, Instant now) {
        TaskEvent event = new TaskEvent(Type.LEASE_EXPIRED, attempt.getTaskId(), jobId, executionId,
                attempt.getAttemptNo(), version, attempt.getWorkerId(), now, null, "Execution lease expired",
                null, false, null);
        return new TaskEvent(event, now, attempt, attempt.getFencingToken());
    }

    TaskEvent atDatabaseTime(Instant now) {
        return new TaskEvent(this, now, leaseSnapshot);
    }

    TaskAttempt getLeaseSnapshot() {
        return leaseSnapshot;
    }

    /** Requests one additional execution against a specific DEAD snapshot. Operator is unverified metadata. */
    public static TaskEvent manualRetry(TaskData snapshot, long expectedVersion, Instant now,
                                        String reason, String operator) {
        Objects.requireNonNull(snapshot, "Task snapshot required");
        if (expectedVersion < 0 || reason == null || reason.isBlank() || reason.length() > 1024
                || (operator != null && (operator.isBlank() || operator.length() > 128))) {
            throw new IllegalArgumentException("Valid version, reason and optional operator required");
        }
        return new TaskEvent(Type.MANUAL_RETRY, snapshot.getId(), snapshot.getJobId(), snapshot.getExecutionId(),
                snapshot.getCurrentAttemptNo(), expectedVersion, null, now, null, null, null, false, null,
                reason, operator);
    }

    public String getManualReason() {
        return manualReason;
    }

    public String getOperator() {
        return operator;
    }

    /** Captures a queued or scanned action, including the Task version that justified it. */
    public static TaskEvent local(Type type, TaskData snapshot, String workerId, Instant now, String error) {
        Objects.requireNonNull(snapshot);
        TaskEvent event = new TaskEvent(type, snapshot.getId(), snapshot.getJobId(), snapshot.getExecutionId(),
                snapshot.getCurrentAttemptNo(), snapshot.getVersion(), workerId, now,
                null, error, null, false, null);
        return new TaskEvent(event, now, null, snapshot.getLastFencingToken());
    }

    /** Captures a physical report or RPC callback; its identity must come from the original execution. */
    public static TaskEvent report(Type type, String taskId, String jobId, String executionId,
                                   int attemptNo, long fencingToken, String workerId, Instant now, String result, String error,
                                   String stack, boolean executionStopped, String stopReason) {
        if (fencingToken <= 0) {
            throw new IllegalArgumentException("Physical reports require an explicit positive fencing token");
        }
        TaskEvent event = new TaskEvent(type, taskId, jobId, executionId, attemptNo, null, workerId, now,
                result, error, stack, executionStopped, stopReason);
        return new TaskEvent(event, now, null, fencingToken);
    }

    public Long getFencingToken() {
        return fencingToken;
    }

    public Type getType() {
        return type;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getJobId() {
        return jobId;
    }

    public String getExecutionId() {
        return executionId;
    }

    public int getAttemptNo() {
        return attemptNo;
    }

    public Long getExpectedVersion() {
        return expectedVersion;
    }

    public String getWorkerId() {
        return workerId;
    }

    public Instant getNow() {
        return now;
    }

    public String getResult() {
        return result;
    }

    public String getError() {
        return error;
    }

    public String getStack() {
        return stack;
    }

    public boolean isExecutionStopped() {
        return executionStopped;
    }

    public String getStopReason() {
        return stopReason;
    }

    String getPreparedAttemptId() {
        return preparedAttemptId;
    }
}
