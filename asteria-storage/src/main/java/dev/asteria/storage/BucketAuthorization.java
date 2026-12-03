package dev.asteria.storage;

import java.util.Optional;

/** Local, conservatively timed view of committed Bucket grants. */
public interface BucketAuthorization {
    Optional<BucketWriteScope> currentScope(int bucketId);
    boolean isCurrent(BucketWriteScope scope);
}
