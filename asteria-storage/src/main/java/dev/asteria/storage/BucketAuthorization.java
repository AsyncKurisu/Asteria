package dev.asteria.storage;

import java.util.Optional;

/** Local, conservatively timed view of committed Bucket grants. */
public interface BucketAuthorization {
    Optional<BucketWriteScope> currentScope(int bucketId);
    boolean isCurrent(BucketWriteScope scope);

    /** Only for callers that independently verify the same Broker session at this boundary. */
    default boolean isLocallyCurrent(BucketWriteScope scope) {
        return isCurrent(scope);
    }
}
