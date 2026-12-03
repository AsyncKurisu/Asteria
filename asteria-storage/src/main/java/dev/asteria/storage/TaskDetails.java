package dev.asteria.storage;

/** Read-only logical Task together with its execution and latest human operation. */
public final class TaskDetails {
    private final TaskData task;
    private final String runId;
    private final String triggerId;
    private final ManualRetryData latestManualRetry;

    public TaskDetails(TaskData task, String runId, String triggerId, ManualRetryData latestManualRetry) {
        this.task = task;
        this.runId = runId;
        this.triggerId = triggerId;
        this.latestManualRetry = latestManualRetry;
    }

    public TaskData getTask() {
        return task;
    }

    public String getRunId() {
        return runId;
    }

    public String getTriggerId() {
        return triggerId;
    }

    public ManualRetryData getLatestManualRetry() {
        return latestManualRetry;
    }
}
