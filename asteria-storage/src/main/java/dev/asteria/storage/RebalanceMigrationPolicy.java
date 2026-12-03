package dev.asteria.storage;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;

/** Validated limits for low-frequency Bucket migration admission and source maintenance. */
public final class RebalanceMigrationPolicy {
    private final int maxConcurrentMigrations;
    private final int batchSize;
    private final long migrationIntervalMillis;
    private final long drainTimeoutMillis;
    private final int maxMigrationAttempts;
    private final long retryDelayMillis;
    private final LongUnaryOperator jitter;

    /** Uses the approved 4 slots, batches of 2, 2s pacing, 5min drain and 3 attempts with 5s retry. */
    public RebalanceMigrationPolicy() {
        this(4, 2, Duration.ofSeconds(2), Duration.ofMinutes(5), 3, Duration.ofSeconds(5),
                bound -> bound == 0 ? 0 : ThreadLocalRandom.current().nextLong(bound + 1));
    }

    public RebalanceMigrationPolicy(int maxConcurrentMigrations, int batchSize, Duration migrationInterval,
                                    Duration drainTimeout, int maxMigrationAttempts, Duration retryDelay,
                                    LongUnaryOperator jitter) {
        if (maxConcurrentMigrations < 1 || batchSize < 1 || batchSize > maxConcurrentMigrations
                || maxMigrationAttempts < 1) {
            throw new IllegalArgumentException("Positive limits and batchSize <= maxConcurrentMigrations required");
        }
        this.maxConcurrentMigrations = maxConcurrentMigrations;
        this.batchSize = batchSize;
        migrationIntervalMillis = millis(migrationInterval);
        drainTimeoutMillis = millis(drainTimeout);
        this.maxMigrationAttempts = maxMigrationAttempts;
        retryDelayMillis = millis(retryDelay);
        this.jitter = Objects.requireNonNull(jitter, "Retry jitter required");
        try {
            Math.addExact(retryDelayMillis, retryDelayMillis / 4);
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Retry delay plus jitter exceeds millisecond range", overflow);
        }
    }

    /** Validates the capacity limit against the persisted cluster configuration. */
    public void validateBucketCount(int bucketCount) {
        if (maxConcurrentMigrations > bucketCount) {
            throw new IllegalArgumentException("maxConcurrentMigrations must not exceed bucketCount");
        }
    }

    public int getMaxConcurrentMigrations() {
        return maxConcurrentMigrations;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public long getMigrationIntervalMillis() {
        return migrationIntervalMillis;
    }

    public long getDrainTimeoutMillis() {
        return drainTimeoutMillis;
    }

    public int getMaxMigrationAttempts() {
        return maxMigrationAttempts;
    }

    public long getRetryDelayMillis() {
        return retryDelayMillis;
    }

    /** Computes a bounded due time before any cancellation writes are committed. */
    public long nextRetryAt(long databaseNow) {
        long bound = retryDelayMillis / 4;
        long extra = jitter.applyAsLong(bound);
        if (extra < 0 || extra > bound) {
            throw new IllegalArgumentException("Retry jitter must be between zero and retryDelay/4");
        }
        return Math.addExact(databaseNow, Math.addExact(retryDelayMillis, extra));
    }

    private static long millis(Duration value) {
        Objects.requireNonNull(value, "Duration required");
        try {
            long millis = value.toMillis();
            if (millis < 1) {
                throw new IllegalArgumentException("Duration must be at least one millisecond");
            }
            return millis;
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Duration exceeds millisecond range", overflow);
        }
    }
}
