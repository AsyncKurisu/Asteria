package dev.asteria.storage;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;

import java.time.Instant;
import java.util.Objects;

/** Immutable snapshot of one attempt; a confirmed terminal attempt is never reused. */
public final class TaskAttempt {
    private final String id;
    private final String taskId;
    private final int attemptNo;
    private final String workerId;
    private final AttemptStatus status;
    private final Instant dispatchedTime;
    private final Instant startedTime;
    private final Instant finishedTime;
    private final String result;
    private final String errorCode;
    private final String errorMessage;
    private final String errorStackTrace;
    private final Instant cancelRequestedAt;
    private final Instant createdTime;
    private final Instant updatedTime;
    private final Long fencingToken;
    private final Instant leaseExpireAt;
    private final long leaseRenewSeq;
    private final Long authorizingBucketEpoch;

    public TaskAttempt(String id,
            String taskId,
            int attemptNo,
            String workerId,
            AttemptStatus status,
            Instant dispatchedTime,
            Instant startedTime,
            Instant finishedTime,
            String result,
            String errorCode,
            String errorMessage,
            String errorStackTrace,
            Instant cancelRequestedAt,
            Instant createdTime,
            Instant updatedTime) {
        this(id, taskId, attemptNo, workerId, status, dispatchedTime, startedTime, finishedTime,
                result, errorCode, errorMessage, errorStackTrace, cancelRequestedAt, createdTime,
                updatedTime, null, null);
    }

    public TaskAttempt(String id, String taskId, int attemptNo, String workerId, AttemptStatus status,
                       Instant dispatchedTime, Instant startedTime, Instant finishedTime, String result,
                       String errorCode, String errorMessage, String errorStackTrace, Instant cancelRequestedAt,
                       Instant createdTime, Instant updatedTime, Long fencingToken, Instant leaseExpireAt) {
        this(id, taskId, attemptNo, workerId, status, dispatchedTime, startedTime, finishedTime,
                result, errorCode, errorMessage, errorStackTrace, cancelRequestedAt, createdTime,
                updatedTime, fencingToken, leaseExpireAt, 0);
    }

    public TaskAttempt(String id, String taskId, int attemptNo, String workerId, AttemptStatus status,
                       Instant dispatchedTime, Instant startedTime, Instant finishedTime, String result,
                       String errorCode, String errorMessage, String errorStackTrace, Instant cancelRequestedAt,
                       Instant createdTime, Instant updatedTime, Long fencingToken, Instant leaseExpireAt,
                       long leaseRenewSeq) {
        this(id, taskId, attemptNo, workerId, status, dispatchedTime, startedTime, finishedTime, result,
                errorCode, errorMessage, errorStackTrace, cancelRequestedAt, createdTime, updatedTime,
                fencingToken, leaseExpireAt, leaseRenewSeq, null);
    }

    public TaskAttempt(String id, String taskId, int attemptNo, String workerId, AttemptStatus status,
                       Instant dispatchedTime, Instant startedTime, Instant finishedTime, String result,
                       String errorCode, String errorMessage, String errorStackTrace, Instant cancelRequestedAt,
                       Instant createdTime, Instant updatedTime, Long fencingToken, Instant leaseExpireAt,
                       long leaseRenewSeq, Long authorizingBucketEpoch) {
        if (authorizingBucketEpoch != null && authorizingBucketEpoch <= 0) {
            throw new IllegalArgumentException("Bucket epoch must be positive");
        }
        if (id == null || id.isBlank() || taskId == null || taskId.isBlank()
                || workerId == null || workerId.isBlank() || workerId.length() > 128 || attemptNo <= 0) {
            throw new IllegalArgumentException("Attempt identity, positive number and Worker required");
        }
        Objects.requireNonNull(status, "Attempt status required");
        Objects.requireNonNull(dispatchedTime, "Dispatch intent time required");
        Objects.requireNonNull(createdTime, "Created time required");
        Objects.requireNonNull(updatedTime, "Updated time required");
        if (status.isTerminal() != (finishedTime != null)) {
            throw new IllegalArgumentException("Only terminal attempts have a finish or ownership-revocation time");
        }
        if ((fencingToken == null) != (leaseExpireAt == null)
                || (fencingToken != null && (fencingToken <= 0 || !leaseExpireAt.isAfter(dispatchedTime)))) {
            throw new IllegalArgumentException("Complete positive token and lease after dispatch required");
        }
        if (leaseRenewSeq < 0 || (fencingToken == null && leaseRenewSeq != 0)) {
            throw new IllegalArgumentException("Renewal sequence must be nonnegative and requires lease metadata");
        }
        this.id = id;
        this.taskId = taskId;
        this.attemptNo = attemptNo;
        this.workerId = workerId;
        this.status = status;
        this.dispatchedTime = dispatchedTime;
        this.startedTime = startedTime;
        this.finishedTime = finishedTime;
        this.result = result;
        this.errorCode = errorCode;
        this.errorMessage = errorMessage;
        this.errorStackTrace = errorStackTrace;
        this.cancelRequestedAt = cancelRequestedAt;
        this.createdTime = createdTime;
        this.updatedTime = updatedTime;
        this.fencingToken = fencingToken;
        this.leaseExpireAt = leaseExpireAt;
        this.leaseRenewSeq = leaseRenewSeq;
        this.authorizingBucketEpoch = authorizingBucketEpoch;
    }

    /** Mirrors the millisecond columns and insertion-only epoch after a successful write. */
    TaskAttempt storedSnapshot(Long epoch) {
        return new TaskAttempt(id, taskId, attemptNo, workerId, status, millis(dispatchedTime),
                millis(startedTime), millis(finishedTime), result, errorCode, errorMessage, errorStackTrace,
                millis(cancelRequestedAt), millis(createdTime), millis(updatedTime), fencingToken,
                millis(leaseExpireAt), leaseRenewSeq, epoch);
    }

    private static Instant millis(Instant time) {
        return time == null ? null : Instant.ofEpochMilli(time.toEpochMilli());
    }

    public String getId() {
        return id;
    }

    public String getTaskId() {
        return taskId;
    }

    public int getAttemptNo() {
        return attemptNo;
    }

    public String getWorkerId() {
        return workerId;
    }

    public AttemptStatus getStatus() {
        return status;
    }

    public Instant getDispatchedTime() {
        return dispatchedTime;
    }

    public Instant getStartedTime() {
        return startedTime;
    }

    public Instant getFinishedTime() {
        return finishedTime;
    }

    public String getResult() {
        return result;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public String getErrorStackTrace() {
        return errorStackTrace;
    }

    public Instant getCancelRequestedAt() {
        return cancelRequestedAt;
    }

    public Instant getCreatedTime() {
        return createdTime;
    }

    public Instant getUpdatedTime() {
        return updatedTime;
    }

    /** Fixed authorization generation, absent for historical Phase 2 attempts. RPC token fencing is separate. */
    @JsonSerialize(using = ToStringSerializer.class)
    public Long getFencingToken() {
        return fencingToken;
    }

    public Instant getLeaseExpireAt() {
        return leaseExpireAt;
    }

    public Long getAuthorizingBucketEpoch() {
        return authorizingBucketEpoch;
    }

    public long getLeaseRenewSeq() {
        return leaseRenewSeq;
    }
}
