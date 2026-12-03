package dev.asteria.broker.cluster;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/** Counts local queued work, RPC outcomes and callback processing until their actual completion. */
public final class BucketActivity {
    private final ConcurrentHashMap<Integer, Integer> counts = new ConcurrentHashMap<>();

    public Activity begin(int bucketId) {
        counts.compute(bucketId, (key, count) -> count == null ? 1 : count + 1);
        return new Activity(bucketId);
    }

    public boolean isIdle(int bucketId) {
        return !counts.containsKey(bucketId);
    }

    /** Returns whether any locally tracked Bucket work remains. */
    public boolean isIdle() {
        return counts.isEmpty();
    }

    public final class Activity implements AutoCloseable {
        private final int bucketId;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Activity(int bucketId) {
            this.bucketId = bucketId;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                counts.computeIfPresent(bucketId, (key, count) -> count == 1 ? null : count - 1);
            }
        }
    }
}
