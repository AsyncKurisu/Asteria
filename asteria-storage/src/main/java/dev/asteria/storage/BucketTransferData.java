package dev.asteria.storage;

/** Persisted cluster management view. */
public final class BucketTransferData {
    private final String id;
    private final int bucketId;
    private final String sourceBrokerId;
    private final String targetBrokerId;
    private final String status;
    private final String blockedReason;
    private final java.time.Instant createdAt;
    private final java.time.Instant finishedAt;
    private final String origin;
    private final String intentId;

    public BucketTransferData(String id, int bucketId, String sourceBrokerId, String targetBrokerId, String status, String blockedReason, java.time.Instant createdAt, java.time.Instant finishedAt) {
        this(id, bucketId, sourceBrokerId, targetBrokerId, status, blockedReason, createdAt, finishedAt, "MANUAL", null);
    }

    public BucketTransferData(String id, int bucketId, String sourceBrokerId, String targetBrokerId, String status,
                              String blockedReason, java.time.Instant createdAt, java.time.Instant finishedAt,
                              String origin, String intentId) {
        this.id = id;
        this.bucketId = bucketId;
        this.sourceBrokerId = sourceBrokerId;
        this.targetBrokerId = targetBrokerId;
        this.status = status;
        this.blockedReason = blockedReason;
        this.createdAt = createdAt;
        this.finishedAt = finishedAt;
        this.origin = origin;
        this.intentId = intentId;
    }

    public String getId() {
        return id;
    }

    public int getBucketId() {
        return bucketId;
    }

    public String getSourceBrokerId() {
        return sourceBrokerId;
    }

    public String getTargetBrokerId() {
        return targetBrokerId;
    }

    public String getStatus() {
        return status;
    }

    public String getBlockedReason() {
        return blockedReason;
    }

    public java.time.Instant getCreatedAt() {
        return createdAt;
    }

    public java.time.Instant getFinishedAt() {
        return finishedAt;
    }

    public String getOrigin() {
        return origin;
    }

    public String getIntentId() {
        return intentId;
    }
}
