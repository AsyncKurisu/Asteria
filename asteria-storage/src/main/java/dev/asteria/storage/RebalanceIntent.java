package dev.asteria.storage;

/** Persisted migration intent; creating it does not grant source execution authority. */
public final class RebalanceIntent {
    private final String id;
    private final long planGeneration;
    private final String layoutKey;
    private final int bucketId;
    private final String sourceBrokerId;
    private final String sourceInstanceId;
    private final long sourceEpoch;
    private final String targetBrokerId;
    private final String targetInstanceId;
    private final String status;
    private final int attemptCount;
    private final long nextRetryAtMillis;
    private final String blockedReason;
    private final String transferId;

    public RebalanceIntent(String id, long planGeneration, String layoutKey, int bucketId,
                           String sourceBrokerId, String sourceInstanceId, long sourceEpoch,
                           String targetBrokerId, String targetInstanceId, String status,
                           int attemptCount, long nextRetryAtMillis, String blockedReason, String transferId) {
        this.id = id;
        this.planGeneration = planGeneration;
        this.layoutKey = layoutKey;
        this.bucketId = bucketId;
        this.sourceBrokerId = sourceBrokerId;
        this.sourceInstanceId = sourceInstanceId;
        this.sourceEpoch = sourceEpoch;
        this.targetBrokerId = targetBrokerId;
        this.targetInstanceId = targetInstanceId;
        this.status = status;
        this.attemptCount = attemptCount;
        this.nextRetryAtMillis = nextRetryAtMillis;
        this.blockedReason = blockedReason;
        this.transferId = transferId;
    }

    public String getId() {
        return id;
    }

    public long getPlanGeneration() {
        return planGeneration;
    }

    public String getLayoutKey() {
        return layoutKey;
    }

    public int getBucketId() {
        return bucketId;
    }

    public String getSourceBrokerId() {
        return sourceBrokerId;
    }

    public String getSourceInstanceId() {
        return sourceInstanceId;
    }

    public long getSourceEpoch() {
        return sourceEpoch;
    }

    public String getTargetBrokerId() {
        return targetBrokerId;
    }

    public String getTargetInstanceId() {
        return targetInstanceId;
    }

    public String getStatus() {
        return status;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public long getNextRetryAtMillis() {
        return nextRetryAtMillis;
    }

    public String getBlockedReason() {
        return blockedReason;
    }

    public String getTransferId() {
        return transferId;
    }
}
