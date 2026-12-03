package dev.asteria.storage;

import java.util.Objects;

/** Immutable authorization identity captured before a Bucket-dependent operation is queued. */
public final class BucketWriteScope {
    private final int bucketId;
    private final String brokerId;
    private final String instanceId;
    private final long epoch;

    public BucketWriteScope(int bucketId, String brokerId, String instanceId, long epoch) {
        if (bucketId < 0 || epoch <= 0 || brokerId == null || brokerId.isBlank()
                || instanceId == null || instanceId.isBlank()) {
            throw new IllegalArgumentException("Invalid Bucket grant");
        }
        this.bucketId = bucketId;
        this.brokerId = brokerId;
        this.instanceId = instanceId;
        this.epoch = epoch;
    }

    public int getBucketId() {
        return bucketId;
    }
    public String getBrokerId() {
        return brokerId;
    }
    public String getInstanceId() {
        return instanceId;
    }
    public long getEpoch() {
        return epoch;
    }

    public boolean sameGrant(BucketWriteScope other) {
        return other != null && bucketId == other.bucketId && epoch == other.epoch
                && Objects.equals(brokerId, other.brokerId) && Objects.equals(instanceId, other.instanceId);
    }
}
