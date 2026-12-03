package dev.asteria.storage;

import java.time.Instant;
import java.util.Objects;

/** Persisted cluster management view. */
public final class BucketData {
    private final int id;
    private final String ownerBrokerId;
    private final String state;
    private final String transferId;
    private final long epoch;
    private final String ownerInstanceId;
    private final Instant leaseExpireAt;
    private final Instant updatedAt;

    /** Legacy construction represents an unbound snapshot, never a usable lease grant. */
    public BucketData(int id, String ownerBrokerId, String state, String transferId) {
        this(id, ownerBrokerId, state, transferId, 1, null, Instant.EPOCH, Instant.EPOCH);
    }

    public BucketData(int id, String ownerBrokerId, String state, String transferId,
                      long epoch, String ownerInstanceId, Instant leaseExpireAt, Instant updatedAt) {
        if (id < 0 || epoch < 1) {
            throw new IllegalArgumentException("Nonnegative Bucket ID and positive epoch required");
        }
        this.id = id;
        this.ownerBrokerId = Objects.requireNonNull(ownerBrokerId, "Owner Broker required");
        this.state = Objects.requireNonNull(state, "Bucket state required");
        this.transferId = transferId;
        this.epoch = epoch;
        this.ownerInstanceId = ownerInstanceId;
        this.leaseExpireAt = Objects.requireNonNull(leaseExpireAt, "Lease expiry required");
        this.updatedAt = Objects.requireNonNull(updatedAt, "Update time required");
    }

    public int getId() {
        return id;
    }

    public String getOwnerBrokerId() {
        return ownerBrokerId;
    }

    public String getState() {
        return state;
    }

    public String getTransferId() {
        return transferId;
    }

    public long getEpoch() {
        return epoch;
    }

    /** Null denotes an unbound reservation, not an authenticated ownership session. */
    public String getOwnerInstanceId() {
        return ownerInstanceId;
    }

    public Instant getLeaseExpireAt() {
        return leaseExpireAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
