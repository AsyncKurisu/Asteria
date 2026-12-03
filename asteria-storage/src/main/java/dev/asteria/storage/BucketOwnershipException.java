package dev.asteria.storage;

import java.time.Instant;

/** A root operation was sent to a different owner or a draining partition. */
public final class BucketOwnershipException extends IllegalStateException {
    private final int bucketId;
    private final String ownerBrokerId;
    private final String ownerHttpAddress;
    private final Long epoch;
    private final Instant leaseExpireAt;
    private final String state;
    private final Boolean valid;

    public BucketOwnershipException(int bucketId, String ownerBrokerId, String ownerHttpAddress, String state) {
        this(bucketId, ownerBrokerId, ownerHttpAddress, state, null, null);
    }

    public BucketOwnershipException(int bucketId, String ownerBrokerId, String ownerHttpAddress, String state,
                                    Long epoch, Instant leaseExpireAt) {
        this(bucketId, ownerBrokerId, ownerHttpAddress, state, epoch, leaseExpireAt, null);
    }

    public BucketOwnershipException(int bucketId, String ownerBrokerId, String ownerHttpAddress, String state,
                                    Long epoch, Instant leaseExpireAt, Boolean valid) {
        super("Bucket " + bucketId + " is " + state + " and belongs to " + ownerBrokerId);
        this.bucketId = bucketId;
        this.ownerBrokerId = ownerBrokerId;
        this.ownerHttpAddress = ownerHttpAddress;
        this.epoch = epoch;
        this.leaseExpireAt = leaseExpireAt;
        this.state = state;
        this.valid = valid;
    }

    public Long getEpoch() {
        return epoch;
    }

    public Instant getLeaseExpireAt() {
        return leaseExpireAt;
    }

    public String getState() {
        return state;
    }

    public Boolean getValid() {
        return valid;
    }

    public int getBucketId() {
        return bucketId;
    }

    public String getOwnerBrokerId() {
        return ownerBrokerId;
    }

    public String getOwnerHttpAddress() {
        return ownerHttpAddress;
    }
}
