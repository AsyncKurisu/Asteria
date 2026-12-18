package dev.asteria.broker.task;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;

/** Capacity delay settings, independent of the business retry policy. */
public final class DelaySettings {
    private final long minMillis;
    private final long maxMillis;
    private final long scanIntervalMillis;
    private final int batchSize;

    public DelaySettings(Duration minInterval, Duration maxInterval, Duration scanInterval, int batchSize) {
        minMillis = positiveMillis(minInterval, "delay-min-interval");
        maxMillis = positiveMillis(maxInterval, "delay-max-interval");
        scanIntervalMillis = positiveMillis(scanInterval, "delay-scan-interval");
        if (maxMillis < minMillis || maxInterval.compareTo(minInterval) < 0) {
            throw new IllegalArgumentException("delay-max-interval must be at least delay-min-interval");
        }
        if (batchSize < 1 || batchSize > 256) {
            throw new IllegalArgumentException("delay-batch-size must be in [1, 256]");
        }
        this.batchSize = batchSize;
    }

    public static DelaySettings defaults() {
        return new DelaySettings(Duration.ofMillis(250), Duration.ofSeconds(1), Duration.ofMillis(250), 64);
    }

    Duration nextDelay() {
        return nextDelay(ThreadLocalRandom.current()::nextLong);
    }

    Duration graduatedDelay(long previousDelays) {
        return graduatedDelay(previousDelays, ThreadLocalRandom.current()::nextLong);
    }

    Duration graduatedDelay(long previousDelays, LongUnaryOperator randomBelow) {
        int tier = (int) Math.min(4, previousDelays);
        long lower = scaled(tier == 4 ? 10 : 1 << tier);
        long upper = switch (tier) {
            case 0 -> scaled(3);
            case 1 -> scaled(6);
            case 2 -> scaled(10);
            case 3 -> scaled(20);
            default -> maxMillis;
        };
        return Duration.ofMillis(lower + randomBelow.applyAsLong(upper - lower + 1));
    }

    private long scaled(int factor) {
        return minMillis > maxMillis / factor ? maxMillis : minMillis * factor;
    }

    Duration nextDelay(LongUnaryOperator randomBelow) {
        long choices = maxMillis - minMillis + 1;
        return Duration.ofMillis(minMillis + randomBelow.applyAsLong(choices));
    }

    public long scanIntervalMillis() {
        return scanIntervalMillis;
    }

    long minimumDelayNanos() {
        return java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(minMillis);
    }

    public int batchSize() {
        return batchSize;
    }

    private static long positiveMillis(Duration interval, String property) {
        try {
            if (interval != null && interval.toMillis() > 0) {
                return interval.toMillis();
            }
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(property + " exceeds the millisecond range", overflow);
        }
        throw new IllegalArgumentException(property + " must be at least one millisecond");
    }
}
