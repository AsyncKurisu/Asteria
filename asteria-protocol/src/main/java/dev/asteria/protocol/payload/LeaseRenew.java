package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

/** Worker renewal for exactly one leased physical attempt and renewal sequence. */
public final class LeaseRenew implements AttemptPayload {
    private final String jobId;
    private final String taskId;
    private final String workerId;
    private final String executionId;
    private final int attemptNo;
    private final String fencingToken;
    private final long renewSeq;

    @JsonCreator
    public LeaseRenew(
            @JsonProperty("jobId") String jobId,
            @JsonProperty("taskId") String taskId,
            @JsonProperty("workerId") String workerId,
            @JsonProperty("executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty("fencingToken")
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "renewSeq", required = true)
            @JsonDeserialize(using = Fields.RenewSeqDeserializer.class) long renewSeq) {
        Fields.text(jobId, "jobId");
        Fields.text(workerId, "workerId");
        Fields.attempt(taskId, executionId, attemptNo);
        Fields.renewal(fencingToken, renewSeq);
        this.jobId = jobId;
        this.taskId = taskId;
        this.workerId = workerId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        this.fencingToken = fencingToken;
        this.renewSeq = renewSeq;
    }

    public String getJobId() {
        return jobId;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getWorkerId() {
        return workerId;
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
}
