package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.time.Instant;
import java.util.Objects;

/** Broker renewal decision with the exact request identity and remaining lease budget. */
public final class LeaseRenewAck implements AttemptPayload {
    private final String taskId;
    private final String executionId;
    private final int attemptNo;
    private final String fencingToken;
    private final long renewSeq;
    private final ReportDisposition disposition;
    private final Instant leaseExpireAt;
    private final Long remainingLeaseMillis;
    private final String message;

    private final String rejectionCode;

    public LeaseRenewAck(
            @JsonProperty("taskId") String taskId,
            @JsonProperty("executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty("fencingToken")
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "renewSeq", required = true)
            @JsonDeserialize(using = Fields.RenewSeqDeserializer.class) long renewSeq,
            @JsonProperty(value = "disposition", required = true) ReportDisposition disposition,
            @JsonProperty("leaseExpireAt") Instant leaseExpireAt,
            @JsonProperty("remainingLeaseMillis")
            @JsonDeserialize(using = Fields.LeaseDurationDeserializer.class) Long remainingLeaseMillis,
            @JsonProperty("message") String message) {
        this(taskId, executionId, attemptNo, fencingToken, renewSeq, disposition, leaseExpireAt, remainingLeaseMillis, message, null);
    }

    @JsonCreator
    public LeaseRenewAck(
            @JsonProperty("taskId") String taskId,
            @JsonProperty("executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty("fencingToken")
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "renewSeq", required = true)
            @JsonDeserialize(using = Fields.RenewSeqDeserializer.class) long renewSeq,
            @JsonProperty(value = "disposition", required = true) ReportDisposition disposition,
            @JsonProperty("leaseExpireAt") Instant leaseExpireAt,
            @JsonProperty("remainingLeaseMillis")
            @JsonDeserialize(using = Fields.LeaseDurationDeserializer.class) Long remainingLeaseMillis,
            @JsonProperty("message") String message,
            @JsonProperty("rejectionCode") String rejectionCode) {
        Fields.attempt(taskId, executionId, attemptNo);
        Fields.renewal(fencingToken, renewSeq);
        Objects.requireNonNull(disposition, "disposition");
        if (disposition == ReportDisposition.REJECTED) {
            if (leaseExpireAt != null || remainingLeaseMillis != null) {
                throw new IllegalArgumentException("rejected renewal must not carry lease metadata");
            }
        } else if (leaseExpireAt == null || remainingLeaseMillis == null || remainingLeaseMillis <= 0) {
            throw new IllegalArgumentException("accepted renewal requires expiry and positive remaining lease");
        }
        this.taskId = taskId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        this.fencingToken = fencingToken;
        this.renewSeq = renewSeq;
        this.disposition = disposition;
        this.leaseExpireAt = leaseExpireAt;
        this.remainingLeaseMillis = remainingLeaseMillis;
        if (rejectionCode != null && (disposition != ReportDisposition.REJECTED
                || !(rejectionCode.equals("STALE_ATTEMPT") || rejectionCode.equals("LEASE_EXPIRED")
                    || rejectionCode.equals("BROKER_FENCED")))) {
            throw new IllegalArgumentException("invalid rejectionCode");
        }
        this.message = message;
        this.rejectionCode = rejectionCode;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getExecutionId() {
        return executionId;
    }

    public int getAttemptNo() {
        return attemptNo;
    }

    public String getFencingToken() {
        return fencingToken;
    }

    public long getRenewSeq() {
        return renewSeq;
    }

    public ReportDisposition getDisposition() {
        return disposition;
    }

    public Instant getLeaseExpireAt() {
        return leaseExpireAt;
    }

    public Long getRemainingLeaseMillis() {
        return remainingLeaseMillis;
    }

    public String getRejectionCode() {
        return rejectionCode;
    }

    public String getMessage() {
        return message;
    }
}
