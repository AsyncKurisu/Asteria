package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.time.Instant;

/** Worker asks permission to begin; business invocation must wait for ReportAck acceptance. */
public final class TaskStarted implements AttemptPayload {

    private final String jobId;

    private final String taskId;

    private final String executionId;

    private final int attemptNo;

    private final String fencingToken;

    private final String workerId;

    private final Instant reportedAt;

    @JsonCreator
    public TaskStarted(
            @JsonProperty(value = "jobId") String jobId,
            @JsonProperty(value = "taskId") String taskId,
            @JsonProperty(value = "executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty(value = "fencingToken", required = true)
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "workerId") String workerId,
            @JsonProperty(value = "reportedAt") Instant reportedAt) {
        Fields.report(jobId, taskId, workerId, reportedAt);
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
}
