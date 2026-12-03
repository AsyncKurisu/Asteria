package dev.asteria.storage;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Bounded, ID-ordered expiry observations and the database time used to select them. */
public final class ExpiredBucketBatch {
    private final List<BucketData> buckets;
    private final Instant databaseTime;

    public ExpiredBucketBatch(List<BucketData> buckets, Instant databaseTime) {
        this.buckets = List.copyOf(buckets);
        this.databaseTime = Objects.requireNonNull(databaseTime, "Database time required");
    }

    public List<BucketData> getBuckets() {
        return buckets;
    }

    public Instant getDatabaseTime() {
        return databaseTime;
    }
}
