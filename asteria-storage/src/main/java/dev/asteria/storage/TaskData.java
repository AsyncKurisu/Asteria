package dev.asteria.storage;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;

import java.time.Instant;
import java.util.Objects;

/** Immutable query snapshot of a logical Task and its current execution summary. */
public final class TaskData {
    private final String id;
    private final String jobId;
    private final String executionId;
    private final int currentAttemptNo;
    private final String workerId;
    private final String targetWorkerId;
    private final String status;
    private final String result;
    private final String errorMessage;
    private final String errorStackTrace;
    private final Instant createdTime;
    private final Instant startedTime;
    private final Instant finishedTime;
    private final int retryCount;
    private final Instant timeoutAt;
    private final Instant cancelRequestedAt;
    private final Instant updatedTime;
    private final long version;
    private final Instant nextRetryAt;
    private final Instant deadAt;
    private final long lastFencingToken;
    private final Instant nextDispatchAt;
    private final DelayReason delayReason;
    private final long delayCount;
    private final RejectionReason rejectionReason;

    public TaskData(String id,
            String jobId,
            String executionId,
            int currentAttemptNo,
            String workerId,
            String targetWorkerId,
            String status,
            String result,
            String errorMessage,
            String errorStackTrace,
            Instant createdTime,
            Instant startedTime,
            Instant finishedTime,
            int retryCount,
            Instant timeoutAt,
            Instant cancelRequestedAt,
            Instant updatedTime,
            long version) {
        this(id, jobId, executionId, currentAttemptNo, workerId, targetWorkerId, status, result,
                errorMessage, errorStackTrace, createdTime, startedTime, finishedTime, retryCount,
                timeoutAt, cancelRequestedAt, updatedTime, version, null);
    }

    public TaskData(String id, String jobId, String executionId, int currentAttemptNo, String workerId,
                    String targetWorkerId, String status, String result, String errorMessage,
                    String errorStackTrace, Instant createdTime, Instant startedTime, Instant finishedTime,
                    int retryCount, Instant timeoutAt, Instant cancelRequestedAt, Instant updatedTime,
                    long version, Instant nextRetryAt) {
        this(id, jobId, executionId, currentAttemptNo, workerId, targetWorkerId, status, result,
                errorMessage, errorStackTrace, createdTime, startedTime, finishedTime, retryCount,
                timeoutAt, cancelRequestedAt, updatedTime, version, nextRetryAt, null);
    }

    public TaskData(String id, String jobId, String executionId, int currentAttemptNo, String workerId,
                    String targetWorkerId, String status, String result, String errorMessage,
                    String errorStackTrace, Instant createdTime, Instant startedTime, Instant finishedTime,
                    int retryCount, Instant timeoutAt, Instant cancelRequestedAt, Instant updatedTime,
                    long version, Instant nextRetryAt, Instant deadAt) {
        this(id, jobId, executionId, currentAttemptNo, workerId, targetWorkerId, status, result,
                errorMessage, errorStackTrace, createdTime, startedTime, finishedTime, retryCount,
                timeoutAt, cancelRequestedAt, updatedTime, version, nextRetryAt, deadAt, 0);
    }

    public TaskData(String id, String jobId, String executionId, int currentAttemptNo, String workerId,
                    String targetWorkerId, String status, String result, String errorMessage,
                    String errorStackTrace, Instant createdTime, Instant startedTime, Instant finishedTime,
                    int retryCount, Instant timeoutAt, Instant cancelRequestedAt, Instant updatedTime,
                    long version, Instant nextRetryAt, Instant deadAt, long lastFencingToken) {
        this(id, jobId, executionId, currentAttemptNo, workerId, targetWorkerId, status, result,
                errorMessage, errorStackTrace, createdTime, startedTime, finishedTime, retryCount,
                timeoutAt, cancelRequestedAt, updatedTime, version, nextRetryAt, deadAt, lastFencingToken,
                null, null, 0);
    }

    public TaskData(String id, String jobId, String executionId, int currentAttemptNo, String workerId,
                    String targetWorkerId, String status, String result, String errorMessage,
                    String errorStackTrace, Instant createdTime, Instant startedTime, Instant finishedTime,
                    int retryCount, Instant timeoutAt, Instant cancelRequestedAt, Instant updatedTime,
                    long version, Instant nextRetryAt, Instant deadAt, long lastFencingToken,
                    Instant nextDispatchAt, DelayReason delayReason, long delayCount) {
        this(id, jobId, executionId, currentAttemptNo, workerId, targetWorkerId, status, result,
                errorMessage, errorStackTrace, createdTime, startedTime, finishedTime, retryCount,
                timeoutAt, cancelRequestedAt, updatedTime, version, nextRetryAt, deadAt, lastFencingToken,
                nextDispatchAt, delayReason, delayCount, null);
    }

    public TaskData(String id, String jobId, String executionId, int currentAttemptNo, String workerId,
                    String targetWorkerId, String status, String result, String errorMessage,
                    String errorStackTrace, Instant createdTime, Instant startedTime, Instant finishedTime,
                    int retryCount, Instant timeoutAt, Instant cancelRequestedAt, Instant updatedTime,
                    long version, Instant nextRetryAt, Instant deadAt, long lastFencingToken,
                    Instant nextDispatchAt, DelayReason delayReason, long delayCount, RejectionReason rejectionReason) {
        Objects.requireNonNull(executionId, "Execution ID required");
        Objects.requireNonNull(updatedTime, "Updated time required");
        if (currentAttemptNo < 0 || retryCount < 0 || version < 0 || lastFencingToken < 0 || delayCount < 0) {
            throw new IllegalArgumentException("Task counters must be nonnegative");
        }
        boolean delayed = "DELAYED".equals(status);
        if (delayed != (nextDispatchAt != null) || (delayed && (delayReason == null || delayCount == 0))) {
            throw new IllegalArgumentException("DELAYED requires a dispatch time, reason and positive delay count");
        }
        if (rejectionReason != null && !"DEAD".equals(status)) {
            throw new IllegalArgumentException("A rejected Task must be DEAD");
        }
        this.id = id;
        this.jobId = jobId;
        this.executionId = executionId;
        this.currentAttemptNo = currentAttemptNo;
        this.workerId = workerId;
        this.targetWorkerId = targetWorkerId;
        this.status = status;
        this.result = result;
        this.errorMessage = errorMessage;
        this.errorStackTrace = errorStackTrace;
        this.createdTime = createdTime;
        this.startedTime = startedTime;
        this.finishedTime = finishedTime;
        this.retryCount = retryCount;
        this.timeoutAt = timeoutAt;
        this.cancelRequestedAt = cancelRequestedAt;
        this.updatedTime = updatedTime;
        this.version = version;
        this.nextRetryAt = nextRetryAt;
        this.deadAt = deadAt;
        this.lastFencingToken = lastFencingToken;
        this.nextDispatchAt = nextDispatchAt;
        this.delayReason = delayReason;
        this.delayCount = delayCount;
        this.rejectionReason = rejectionReason;
    }

    public String getId() {
        return id;
    }

    public String getJobId() {
        return jobId;
    }

    public String getExecutionId() {
        return executionId;
    }

    public int getCurrentAttemptNo() {
        return currentAttemptNo;
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getTargetWorkerId() {
        return targetWorkerId;
    }

    public String getStatus() {
        return status;
    }

    public String getResult() {
        return result;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public String getErrorStackTrace() {
        return errorStackTrace;
    }

    public Instant getCreatedTime() {
        return createdTime;
    }

    public Instant getStartedTime() {
        return startedTime;
    }

    public Instant getFinishedTime() {
        return finishedTime;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public Instant getTimeoutAt() {
        return timeoutAt;
    }

    public Instant getCancelRequestedAt() {
        return cancelRequestedAt;
    }

    public Instant getUpdatedTime() {
        return updatedTime;
    }

    public long getVersion() {
        return version;
    }

    /** Time this logical Task most recently entered DEAD; null outside DEAD. */
    public Instant getDeadAt() {
        return deadAt;
    }

    public Instant getNextRetryAt() {
        return nextRetryAt;
    }

    /** Largest token allocated within this logical Task; not a global sequence or an enforced lease. */
    @JsonSerialize(using = ToStringSerializer.class)
    public long getLastFencingToken() {
        return lastFencingToken;
    }

    /** Time at which a current DELAYED Task may be released. */
    public Instant getNextDispatchAt() {
        return nextDispatchAt;
    }

    public DelayReason getDelayReason() {
        return delayReason;
    }

    /** Cumulative successful deferrals of this logical Task, independent of its retry count. */
    public long getDelayCount() {
        return delayCount;
    }

    public RejectionReason getRejectionReason() {
        return rejectionReason;
    }
}
