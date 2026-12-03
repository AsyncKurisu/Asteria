package dev.asteria.storage;

import java.time.Instant;
import java.util.List;

/** Immutable query snapshot of persisted run data. */
public final class RunData {
    private final String id;
    private final String triggerId;
    private final int revision;
    private final String configuration;
    private final String status;
    private final String occurrenceId;
    private final String workflowId;
    private final Integer workflowRevision;
    private final Instant createdTime;
    private final Instant finishedTime;
    private final List<JobData> jobs;
    private final int bucketId;
    private final String brokerId;
    private final Long ownerEpoch;
    private final BucketWriteScope scope;

    public RunData(String id, String triggerId, int revision, String configuration, String status,
                   String occurrenceId, String workflowId, Integer workflowRevision,
                   Instant createdTime, Instant finishedTime, List<JobData> jobs, int bucketId, String brokerId) {
        this(id, triggerId, revision, configuration, status, occurrenceId, workflowId, workflowRevision,
                createdTime, finishedTime, jobs, bucketId, brokerId, null, null);
    }

    public RunData(String id, String triggerId, int revision, String configuration, String status,
                   String occurrenceId, String workflowId, Integer workflowRevision, Instant createdTime,
                   Instant finishedTime, List<JobData> jobs, int bucketId, String brokerId, Long ownerEpoch,
                   BucketWriteScope scope) {
        this.id = id;
        this.triggerId = triggerId;
        this.revision = revision;
        this.configuration = configuration;
        this.status = status;
        this.occurrenceId = occurrenceId;
        this.workflowId = workflowId;
        this.workflowRevision = workflowRevision;
        this.createdTime = createdTime;
        this.finishedTime = finishedTime;
        this.jobs = List.copyOf(jobs);
        this.bucketId = bucketId;
        this.brokerId = brokerId;
        this.ownerEpoch = ownerEpoch;
        this.scope = scope;
    }

    public String getId() {
        return id;
    }

    public String getTriggerId() {
        return triggerId;
    }

    public int getRevision() {
        return revision;
    }

    public String getConfiguration() {
        return configuration;
    }

    public String getStatus() {
        return status;
    }

    public String getOccurrenceId() {
        return occurrenceId;
    }

    public String getWorkflowId() { return workflowId; }

    public Integer getWorkflowRevision() { return workflowRevision; }

    public Instant getCreatedTime() {
        return createdTime;
    }

    public Instant getFinishedTime() {
        return finishedTime;
    }

    public List<JobData> getJobs() {
        return jobs;
    }

    public int getBucketId() {
        return bucketId;
    }

    RunData withScope(BucketWriteScope capturedScope) {
        return new RunData(id, triggerId, revision, configuration, status, occurrenceId, workflowId,
                workflowRevision, createdTime, finishedTime, jobs, bucketId, brokerId, ownerEpoch, capturedScope);
    }

    public Long getOwnerEpoch() {
        return ownerEpoch;
    }

    @com.fasterxml.jackson.annotation.JsonIgnore
    public BucketWriteScope getScope() {
        return scope;
    }

    public String getBrokerId() {
        return brokerId;
    }
}
