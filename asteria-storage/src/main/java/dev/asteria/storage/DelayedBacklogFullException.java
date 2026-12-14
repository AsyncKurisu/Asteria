package dev.asteria.storage;

/** A request was rejected before admission because the locked Bucket has no delay slots. */
public final class DelayedBacklogFullException extends RuntimeException {
    private final int bucketId;

    public DelayedBacklogFullException(int bucketId) {
        super("Delayed Task backlog is full for Bucket " + bucketId);
        this.bucketId = bucketId;
    }

    public int getBucketId() {
        return bucketId;
    }

    public RejectionReason getReason() {
        return RejectionReason.DELAYED_BACKLOG_FULL;
    }
}
