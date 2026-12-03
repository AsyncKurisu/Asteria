package dev.asteria.storage;

import java.util.List;

/** Immutable query snapshot of persisted job data. */
public final class JobData {
    private final String id;
    private final String runId;
    private final String status;
    private final String result;
    private final String errorMessage;
    private final String nodeKey;
    private final String nodeType;
    private final String configuration;
    private final List<TaskData> tasks;

    public JobData(String id,
            String runId,
            String status,
            String result,
            String errorMessage,
            List<TaskData> tasks) {
        this(id, runId, status, result, errorMessage, null, null, null, tasks);
    }

    public JobData(String id, String runId, String status, String result, String errorMessage,
                   String nodeKey, String nodeType, String configuration, List<TaskData> tasks) {
        this.id = id;
        this.runId = runId;
        this.status = status;
        this.result = result;
        this.errorMessage = errorMessage;
        this.nodeKey = nodeKey;
        this.nodeType = nodeType;
        this.configuration = configuration;
        this.tasks = List.copyOf(tasks);
    }

    public String getId() {
        return id;
    }

    public String getRunId() {
        return runId;
    }

    public String getStatus() {
        return status;
    }

    public String getResult() {
        return result;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public String getNodeKey() { return nodeKey; }

    public String getNodeType() { return nodeType; }

    public String getConfiguration() { return configuration; }

    public List<TaskData> getTasks() {
        return tasks;
    }
}
