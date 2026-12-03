package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.util.Objects;

/** Receipt/acceptance of cancellation only; actual exit is reported through TaskStopped. */
public final class CancelResult implements AttemptPayload {

    private final String taskId;

    private final String executionId;

    private final int attemptNo;

    private final String fencingToken;

    private final CancelStatus status;

    private final String message;

    @JsonCreator
    public CancelResult(
            @JsonProperty(value = "taskId") String taskId,
            @JsonProperty(value = "executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty(value = "fencingToken", required = true)
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "status") CancelStatus status,
            @JsonProperty(value = "message") String message) {
        Fields.attempt(taskId, executionId, attemptNo);
        this.taskId = taskId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        Fields.text(fencingToken, "fencingToken");
        Fields.fencingToken(fencingToken);
        this.fencingToken = fencingToken;
        Objects.requireNonNull(status, "status");
        this.status = status;
        this.message = message;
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

    public CancelStatus getStatus() {
        return status;
    }

    public String getMessage() {
        return message;
    }
}
