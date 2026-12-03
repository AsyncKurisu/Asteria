package dev.asteria.storage;

/** Deterministic zero-based partition assignment shared by migration and runtime. */
public final class BucketAssignment {
    private BucketAssignment() {
    }

    public static int bucketFor(String resourceId, int bucketCount) {
        if (resourceId == null || bucketCount <= 0) {
            throw new IllegalArgumentException("resourceId is required and bucketCount must be positive");
        }
        return Math.floorMod(resourceId.hashCode(), bucketCount);
    }
}
