package dev.asteria.broker.trigger;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.broker.worker.selection.DispatchOptions;

/** Executor configuration stored in a draft and frozen on publication. */
public final class ExecutorConfiguration {
    private final String applicationName;
    private final String executorName;
    private final JsonNode parameters;
    private final DispatchOptions dispatch;
    private final ScheduleConfiguration schedule;
    private final RetryConfiguration retry;
    private final long timeoutMillis;
    private final String executionMode;
    private final String targetType;
    private final String workflowId;
    private final Integer workflowRevision;

    /** Creates a legacy executor configuration with the default random dispatch strategy. */
    public ExecutorConfiguration(String applicationName, String executorName, JsonNode parameters) {
        this(applicationName, executorName, parameters, null, null, null, 0L, null);
    }

    public ExecutorConfiguration(String applicationName, String executorName, JsonNode parameters,
                                 DispatchOptions dispatch) {
        this(applicationName, executorName, parameters, dispatch, null, null, 0L, null);
    }

    public ExecutorConfiguration(String applicationName, String executorName, JsonNode parameters,
                                 DispatchOptions dispatch, ScheduleConfiguration schedule) {
        this(applicationName, executorName, parameters, dispatch, schedule, null, 0L, null);
    }

    public ExecutorConfiguration(String applicationName, String executorName, JsonNode parameters,
                                 DispatchOptions dispatch, ScheduleConfiguration schedule, RetryConfiguration retry,
                                 Long timeoutMillis) {
        this(applicationName, executorName, parameters, dispatch, schedule, retry, timeoutMillis, null);
    }

    public ExecutorConfiguration(String applicationName, String executorName, JsonNode parameters,
                                 DispatchOptions dispatch, ScheduleConfiguration schedule, RetryConfiguration retry,
                                 Long timeoutMillis, String executionMode) {
        this(applicationName, executorName, parameters, dispatch, schedule, retry, timeoutMillis, executionMode,
                null, null, null);
    }

    @JsonCreator
    public ExecutorConfiguration(@JsonProperty("applicationName") String applicationName,
                                 @JsonProperty("executorName") String executorName,
                                 @JsonProperty("parameters") JsonNode parameters,
                                 @JsonProperty("dispatch") DispatchOptions dispatch,
                                 @JsonProperty("schedule") ScheduleConfiguration schedule,
                                 @JsonProperty("retry") RetryConfiguration retry,
                                 @JsonProperty("timeoutMillis") Long timeoutMillis,
                                 @JsonProperty("executionMode") String executionMode,
                                 @JsonProperty("targetType") String targetType,
                                 @JsonProperty("workflowId") String workflowId,
                                 @JsonProperty("workflowRevision") Integer workflowRevision) {
        this.applicationName = applicationName;
        this.executorName = executorName;
        this.parameters = parameters == null ? null : parameters.deepCopy();
        this.dispatch = dispatch == null ? DispatchOptions.random() : dispatch;
        this.schedule = schedule == null ? new ScheduleConfiguration("MANUAL", null, null, "UTC", null) : schedule;
        this.retry = retry == null ? new RetryConfiguration() : retry;
        this.timeoutMillis = timeoutMillis == null ? 0 : timeoutMillis;
        this.executionMode = executionMode == null ? "SINGLE" : executionMode;
        this.targetType = targetType == null ? "EXECUTOR" : targetType;
        this.workflowId = workflowId;
        this.workflowRevision = workflowRevision;
    }

    /** Incomplete drafts may be saved, but cannot be published. */
    public void validate() {
        if ("WORKFLOW".equals(targetType)) {
            if (workflowId == null || workflowId.isBlank() || workflowRevision == null || workflowRevision < 1) {
                throw new IllegalArgumentException("Workflow target requires a published workflow revision");
            }
            schedule.validate();
            if (!"SINGLE".equals(executionMode)) {
                throw new IllegalArgumentException("Workflow target only supports SINGLE execution mode");
            }
            return;
        }
        if (!"EXECUTOR".equals(targetType)) {
            throw new IllegalArgumentException("Target type must be EXECUTOR or WORKFLOW");
        }
        if (applicationName == null || applicationName.isBlank() || applicationName.length() > 255
                || executorName == null || executorName.isBlank() || executorName.length() > 255) {
            throw new IllegalArgumentException("Application and executor names must contain 1..255 characters");
        }
        dispatch.validate();
        schedule.validate();
        retry.validate();
        if (timeoutMillis < 0) {
            throw new IllegalArgumentException("Timeout must be nonnegative");
        }
        if (!"SINGLE".equals(executionMode) && !"BROADCAST".equals(executionMode)) {
            throw new IllegalArgumentException("Execution mode must be SINGLE or BROADCAST");
        }
        // Leave room for dispatch identifiers and JSON framing, checked again by the protocol at send time.
        if (Json.writeBytes(this).length > ProtocolMessage.MAX_PAYLOAD_BYTES - 2048) {
            throw new IllegalArgumentException("Executor configuration exceeds the dispatch payload limit");
        }
    }

    public String getApplicationName() {
        return applicationName;
    }

    public String getExecutorName() {
        return executorName;
    }

    public JsonNode getParameters() {
        return parameters == null ? null : parameters.deepCopy();
    }

    public DispatchOptions getDispatch() {
        return dispatch;
    }

    public ScheduleConfiguration getSchedule() {
        return schedule;
    }

    public RetryConfiguration getRetry() {
        return retry;
    }

    public long getTimeoutMillis() {
        return timeoutMillis;
    }

    public String getExecutionMode() {
        return executionMode;
    }

    public String getTargetType() { return targetType; }

    public String getWorkflowId() { return workflowId; }

    public Integer getWorkflowRevision() { return workflowRevision; }
}
