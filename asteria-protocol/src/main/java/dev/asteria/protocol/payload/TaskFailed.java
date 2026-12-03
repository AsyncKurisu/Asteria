package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.time.Instant;

/** Failure report; executionStopped indicates whether the previous business call has exited. */
public final class TaskFailed implements AttemptPayload {

    private final String jobId;

    private final String taskId;

    private final String executionId;

    private final int attemptNo;

    private final String fencingToken;

    private final String workerId;

    private final Instant reportedAt;

    private final String errorMessage;

    private final String errorStackTrace;

    private final boolean executionStopped;

    @JsonCreator
    public TaskFailed(
            @JsonProperty(value = "jobId") String jobId,
            @JsonProperty(value = "taskId") String taskId,
            @JsonProperty(value = "executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty(value = "fencingToken", required = true)
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "workerId") String workerId,
            @JsonProperty(value = "reportedAt") Instant reportedAt,
            @JsonProperty(value = "errorMessage") String errorMessage,
            @JsonProperty(value = "errorStackTrace") String errorStackTrace,
            @JsonProperty(value = "executionStopped", required = true) boolean executionStopped) {
        Fields.report(jobId, taskId, workerId, reportedAt);
        Fields.text(errorMessage, "errorMessage");
        this.jobId = jobId;
        Fields.attempt(taskId, executionId, attemptNo);
        this.taskId = taskId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        Fields.text(fencingToken, "fencingToken");
        Fields.fencingToken(fencingToken);
        this.fencingToken = fencingToken;
        this.workerId = workerId;
        this.reportedAt = reportedAt;
        this.errorMessage = errorMessage;
        this.errorStackTrace = errorStackTrace;
        this.executionStopped = executionStopped;
    }

    public String getJobId() {
        return jobId;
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

    public String getTaskId() {
        return taskId;
    }

    public String getWorkerId() {
        return workerId;
    }

    public Instant getReportedAt() {
        return reportedAt;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public String getErrorStackTrace() {
        return errorStackTrace;
    }

    public boolean isExecutionStopped() {
        return executionStopped;
    }
}
