package dev.asteria.storage;

import java.time.Instant;

/** Outcome and current persisted ownership of a conditional operation. */
public final class BucketOwnershipResult {
    private final boolean applied;
    private final BucketData ownership;
    private final String reason;
    private final Instant databaseTime;

    public BucketOwnershipResult(boolean applied, BucketData ownership, String reason) {
        this(applied, ownership, reason, null);
    }

    public BucketOwnershipResult(boolean applied, BucketData ownership, String reason, Instant databaseTime) {
        this.applied = applied;
        this.ownership = ownership;
        this.reason = reason;
        this.databaseTime = databaseTime;
    }

    public Instant getDatabaseTime() {
        return databaseTime;
    }

    public boolean isApplied() {
        return applied;
    }

    public BucketData getOwnership() {
        return ownership;
    }

    public String getReason() {
        return reason;
    }
}
