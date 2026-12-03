package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.time.Instant;

/** Concrete task work; Job and Task IDs are ordinary business associations. */
public final class DispatchTask implements AttemptPayload {

    private final String jobId;

    private final String taskId;

    private final String executionId;

    private final int attemptNo;

    private final String executorName;

    private final JsonNode parameters;

    private final long timeoutMillis;

    private final String runId;

    private final String fencingToken;

    private final Long leaseDurationMillis;

    private final Instant leaseExpireAt;

    /**
     * Creates task work with required lease metadata and isolated JSON parameters.
     * Metadata describes Broker ownership; this payload does not enforce lease or fencing behavior.
     */
    @JsonCreator
    public DispatchTask(
            @JsonProperty(value = "jobId") String jobId,
            @JsonProperty(value = "taskId") String taskId,
            @JsonProperty(value = "executionId") String executionId,
            @JsonProperty(value = "attemptNo", required = true)
            @JsonDeserialize(using = Fields.AttemptNoDeserializer.class) int attemptNo,
            @JsonProperty(value = "executorName") String executorName,
            @JsonProperty(value = "parameters") JsonNode parameters,
            @JsonProperty(value = "timeoutMillis") long timeoutMillis,
            @JsonProperty(value = "runId") String runId,
            @JsonProperty(value = "fencingToken")
            @JsonDeserialize(using = Fields.FencingTokenDeserializer.class) String fencingToken,
            @JsonProperty(value = "leaseDurationMillis")
            @JsonDeserialize(using = Fields.LeaseDurationDeserializer.class) Long leaseDurationMillis,
            @JsonProperty(value = "leaseExpireAt") Instant leaseExpireAt) {
        Fields.text(jobId, "jobId");
        Fields.text(taskId, "taskId");
        Fields.text(executorName, "executorName");
        if (runId != null) {
            Fields.text(runId, "runId");
        }
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be positive");
        }
        parameters = parameters == null || parameters.isNull() ? null : parameters.deepCopy();
        this.jobId = jobId;
        Fields.attempt(taskId, executionId, attemptNo);
        this.taskId = taskId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        this.executorName = executorName;
        this.parameters = parameters;
        this.timeoutMillis = timeoutMillis;
        this.runId = runId;
        {
            if (fencingToken == null || leaseDurationMillis == null || leaseExpireAt == null) {
                throw new IllegalArgumentException("lease metadata must be supplied together");
            }
            Fields.fencingToken(fencingToken);
            if (leaseDurationMillis <= 0) {
                throw new IllegalArgumentException("leaseDurationMillis must be positive");
            }
        }
        this.fencingToken = fencingToken;
        this.leaseDurationMillis = leaseDurationMillis;
        this.leaseExpireAt = leaseExpireAt;
    }

    /** Returns ownership metadata. */
    public String getFencingToken() {
        return fencingToken;
    }

    public Long getLeaseDurationMillis() {
        return leaseDurationMillis;
    }

    public Instant getLeaseExpireAt() {
        return leaseExpireAt;
    }

    public String getJobId() {
        return jobId;
    }

    /** Returns the associated Run ID, or null when no Run is associated. */
    public String getRunId() {
        return runId;
    }

    public String getExecutionId() {
        return executionId;
    }

    public int getAttemptNo() {
        return attemptNo;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getExecutorName() {
        return executorName;
    }

    public long getTimeoutMillis() {
        return timeoutMillis;
    }

    public JsonNode getParameters() {
        return parameters == null ? null : parameters.deepCopy();
    }
}
