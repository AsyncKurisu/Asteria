package dev.asteria.storage;

import java.time.Instant;

/** Persisted human retry request. Operator is a caller assertion, never an authenticated identity. */
public final class ManualRetryData {
    private final String id;
    private final String taskId;
    private final Instant requestedAt;
    private final String brokerId;
    private final String previousBrokerId;
    private final String reason;
    private final String operator;
    private final long sourceVersion;
    private final int previousAttemptNo;
    private final Instant previousDeadAt;
    private final String previousErrorMessage;
    private final Instant previousTimeoutAt;
    private final Instant timeoutAt;
    private final Integer attemptNo;

    public ManualRetryData(String id, String taskId, Instant requestedAt, String brokerId,
                           String previousBrokerId, String reason, String operator, long sourceVersion,
                           int previousAttemptNo, Instant previousDeadAt, String previousErrorMessage,
                           Instant previousTimeoutAt, Instant timeoutAt, Integer attemptNo) {
        this.id = id;
        this.taskId = taskId;
        this.requestedAt = requestedAt;
        this.brokerId = brokerId;
        this.previousBrokerId = previousBrokerId;
        this.reason = reason;
        this.operator = operator;
        this.sourceVersion = sourceVersion;
        this.previousAttemptNo = previousAttemptNo;
        this.previousDeadAt = previousDeadAt;
        this.previousErrorMessage = previousErrorMessage;
        this.previousTimeoutAt = previousTimeoutAt;
        this.timeoutAt = timeoutAt;
        this.attemptNo = attemptNo;
    }

    public String getId() {
        return id;
    }

    public String getTaskId() {
        return taskId;
    }

    public Instant getRequestedAt() {
        return requestedAt;
    }

    public String getBrokerId() {
        return brokerId;
    }

    public String getPreviousBrokerId() {
        return previousBrokerId;
    }

    public String getReason() {
        return reason;
    }

    public String getOperator() {
        return operator;
    }

    public long getSourceVersion() {
        return sourceVersion;
    }

    public int getPreviousAttemptNo() {
        return previousAttemptNo;
    }

    public Instant getPreviousDeadAt() {
        return previousDeadAt;
    }

    public String getPreviousErrorMessage() {
        return previousErrorMessage;
    }

    public Instant getPreviousTimeoutAt() {
        return previousTimeoutAt;
    }

    public Instant getTimeoutAt() {
        return timeoutAt;
    }

    public Integer getAttemptNo() {
        return attemptNo;
    }
}
