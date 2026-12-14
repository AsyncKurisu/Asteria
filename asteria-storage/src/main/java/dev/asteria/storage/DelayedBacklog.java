package dev.asteria.storage;

/** Deterministically shares the cluster-wide delayed Task limit across existing Buckets. */
final class DelayedBacklog {
    static final int DEFAULT_LIMIT = 4096;

    private DelayedBacklog() {
    }

    static int bucketLimit(int totalLimit, int bucketCount, int bucketId) {
        if (bucketCount < 1 || totalLimit < bucketCount || bucketId < 0 || bucketId >= bucketCount) {
            throw new IllegalArgumentException("Delayed backlog limit must cover every configured Bucket");
        }
        return totalLimit / bucketCount + (bucketId < totalLimit % bucketCount ? 1 : 0);
    }
}
