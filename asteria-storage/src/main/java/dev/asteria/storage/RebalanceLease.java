package dev.asteria.storage;

import java.time.Instant;
import java.util.Objects;

/** Database-confirmed coordinator term, independent of Bucket and execution grants. */
public final class RebalanceLease {
    private final String brokerId;
    private final String instanceId;
    private final long coordinationEpoch;
    private final Instant expiresAt;

    public RebalanceLease(String brokerId, String instanceId, long coordinationEpoch, Instant expiresAt) {
        this.brokerId = Objects.requireNonNull(brokerId);
        this.instanceId = Objects.requireNonNull(instanceId);
        if (coordinationEpoch < 1) {
            throw new IllegalArgumentException("Coordinator epoch must be positive");
        }
        this.coordinationEpoch = coordinationEpoch;
        this.expiresAt = Objects.requireNonNull(expiresAt);
    }

    public String getBrokerId() {
        return brokerId;
    }

    public String getInstanceId() {
        return instanceId;
    }

    public long getCoordinationEpoch() {
        return coordinationEpoch;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }
}
