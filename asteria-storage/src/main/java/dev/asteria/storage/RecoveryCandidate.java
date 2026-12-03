package dev.asteria.storage;

import java.util.Objects;

/** A bounded-scan snapshot; the owning transaction must revalidate every captured grant. */
public final class RecoveryCandidate {
    private final int bucketId;
    private final TaskEvent event;

    RecoveryCandidate(int bucketId, TaskEvent event) {
        this.bucketId = bucketId;
        this.event = Objects.requireNonNull(event);
    }

    public int getBucketId() {
        return bucketId;
    }

    public TaskEvent getEvent() {
        return event;
    }
}
