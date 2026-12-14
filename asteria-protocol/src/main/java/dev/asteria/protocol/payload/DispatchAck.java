package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

/** Queue admission only; acceptance does not mean that business execution has started. */
public final class DispatchAck implements AttemptPayload {

    public enum RejectionCode {
        QUEUE_FULL_BEFORE_START
    }

    private final String taskId;

    private final String executionId;

    private final int attemptNo;

    private final String fencingToken;

    private final boolean accepted;

    private final String message;
    private final RejectionCode rejectionCode;

    public DispatchAck(String taskId, String executionId, int attemptNo, String fencingToken,
                       boolean accepted, String message) {
        this(taskId, executionId, attemptNo, fencingToken, accepted, message, null);
    }

    @JsonCreator
    public DispatchAck(
            @JsonProperty(value = "taskId") String taskId,
            @JsonProperty(value = "executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty(value = "fencingToken", required = true)
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "accepted", required = true) boolean accepted,
            @JsonProperty(value = "message") String message,
            @JsonProperty("rejectionCode") RejectionCode rejectionCode) {
        Fields.attempt(taskId, executionId, attemptNo);
        if (accepted && rejectionCode != null) {
            throw new IllegalArgumentException("Accepted dispatch cannot carry a rejection code");
        }
        this.taskId = taskId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        Fields.text(fencingToken, "fencingToken");
        Fields.fencingToken(fencingToken);
        this.fencingToken = fencingToken;
        this.accepted = accepted;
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

    public boolean isAccepted() {
        return accepted;
    }

    public String getMessage() {
        return message;
    }

    /** Optional proof that the Worker refused admission to its queue. */
    public RejectionCode getRejectionCode() {
        return rejectionCode;
    }
}
