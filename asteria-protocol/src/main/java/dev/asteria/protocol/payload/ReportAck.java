package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.util.Objects;

/** Broker lifecycle disposition and echoed attempt identity; the envelope repeats the request ID. */
public final class ReportAck implements AttemptPayload {

    private final String taskId;

    private final String executionId;

    private final int attemptNo;

    private final String fencingToken;

    private final ReportDisposition disposition;

    private final String message;

    private final String rejectionCode;

    public ReportAck(
            @JsonProperty(value = "taskId") String taskId,
            @JsonProperty(value = "executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty(value = "fencingToken", required = true)
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "disposition", required = true) ReportDisposition disposition,
            @JsonProperty(value = "message") String message) {
        this(taskId, executionId, attemptNo, fencingToken, disposition, message, null);
    }

    @JsonCreator
    public ReportAck(
            @JsonProperty("taskId") String taskId,
            @JsonProperty("executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty(value = "fencingToken", required = true)
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "disposition", required = true) ReportDisposition disposition,
            @JsonProperty("message") String message,
            @JsonProperty("rejectionCode") String rejectionCode) {
        Fields.attempt(taskId, executionId, attemptNo);
        this.taskId = taskId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        Fields.text(fencingToken, "fencingToken");
        Fields.fencingToken(fencingToken);
        this.fencingToken = fencingToken;
        this.disposition = Objects.requireNonNull(disposition, "disposition");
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

    public String getFencingToken() {
        return fencingToken;
    }

    public int getAttemptNo() {
        return attemptNo;
    }

    public ReportDisposition getDisposition() {
        return disposition;
    }

    @JsonIgnore
    public boolean isAccepted() {
        return disposition == ReportDisposition.APPLIED || disposition == ReportDisposition.DUPLICATE;
    }

    public String getRejectionCode() {
        return rejectionCode;
    }

    public String getMessage() {
        return message;
    }
}
