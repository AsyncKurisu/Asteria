package dev.asteria.storage;

/** Identity of one renewal operation; network connection authentication remains a Broker concern. */
public final class LeaseRenewal {
    private final String taskId;
    private final String jobId;
    private final String executionId;
    private final int attemptNo;
    private final String workerId;
    private final long fencingToken;
    private final long renewSeq;

    public LeaseRenewal(String taskId, String jobId, String executionId, int attemptNo,
                        String workerId, long fencingToken, long renewSeq) {
        if (taskId == null || taskId.isBlank() || jobId == null || jobId.isBlank()
                || executionId == null || executionId.isBlank() || workerId == null || workerId.isBlank()
                || attemptNo <= 0 || fencingToken <= 0 || renewSeq <= 0) {
            throw new IllegalArgumentException("Renewal requires complete identity, positive token and sequence");
        }
        this.taskId = taskId;
        this.jobId = jobId;
        this.executionId = executionId;
        this.attemptNo = attemptNo;
        this.workerId = workerId;
        this.fencingToken = fencingToken;
        this.renewSeq = renewSeq;
    }

    public String getTaskId() {
        return taskId;
    }
    public String getJobId() {
        return jobId;
    }
    public String getExecutionId() {
        return executionId;
    }
    public int getAttemptNo() {
        return attemptNo;
    }
    public String getWorkerId() {
        return workerId;
    }
    public long getFencingToken() {
        return fencingToken;
    }
    public long getRenewSeq() {
        return renewSeq;
    }
}
