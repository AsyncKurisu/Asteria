package dev.asteria.worker;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.UUID;

/** Stable execution identity and attempt number visible to business executors. */
public final class TaskContext {
    private final String taskId;
    private final String jobId;
    private final String executionId;
    private final int attemptNo;
    private final JsonNode parameters;
    private final String runId;
    private JsonNode result;

    /** Creates an execution context with a stable execution identity and isolated JSON input. */
    public TaskContext(String taskId, String jobId, String executionId, int attemptNo, JsonNode parameters) {
        this(taskId, jobId, executionId, attemptNo, parameters, null);
    }

    /** Creates an execution context with an optional Run association and isolated JSON input. */
    public TaskContext(String taskId, String jobId, String executionId, int attemptNo,
                       JsonNode parameters, String runId) {
        if (taskId == null || taskId.isBlank() || jobId == null || jobId.isBlank()) {
            throw new IllegalArgumentException("Task and job identifiers are required");
        }
        if (executionId == null || !UUID.fromString(executionId).toString().equals(executionId)
                || attemptNo <= 0) {
            throw new IllegalArgumentException("Canonical executionId and positive attemptNo are required");
        }
        if (runId != null && runId.isBlank()) {
            throw new IllegalArgumentException("runId must not be blank");
        }
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        this.taskId = taskId;
        this.jobId = jobId;
        this.parameters = copy(parameters);
        this.runId = runId;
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

    public String getJobId() {
        return jobId;
    }

    /** Returns the associated Run ID, or null when a legacy caller or RPC v2 peer omitted it. */
    public String getRunId() {
        return runId;
    }

    public JsonNode getParameters() {
        return copy(parameters);
    }

    /** Sets the JSON value reported after the executor returns successfully. */
    public void setResult(JsonNode result) {
        this.result = copy(result);
    }

    public JsonNode getResult() {
        return copy(result);
    }

    private static JsonNode copy(JsonNode value) {
        return value == null || value.isNull() ? null : value.deepCopy();
    }
}
