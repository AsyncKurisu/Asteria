package dev.asteria.storage.retry;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Objects;

/** Calculates a persisted delay from a retry index and one externally supplied random sample. */
public final class RetryDelayCalculator {
    private static final MathContext PRECISION = new MathContext(40, RoundingMode.HALF_EVEN);

    /** retryIndex is zero for the first retry; exponential samples must be in [0, 1). */
    public long delayMillis(RetryPolicy policy, int retryIndex, double unitSample) {
        Objects.requireNonNull(policy, "policy");
        if (retryIndex < 0) {
            throw new IllegalArgumentException("retryIndex must be nonnegative");
        }
        if ("FIXED".equals(policy.getType())) {
            return policy.getRetryIntervalMillis();
        }
        if (!Double.isFinite(unitSample) || unitSample < 0 || unitSample >= 1) {
            throw new IllegalArgumentException("unitSample must be in [0, 1)");
        }
        BigDecimal cap = BigDecimal.valueOf(policy.getMaxDelayMillis());
        BigDecimal nominal = BigDecimal.valueOf(policy.getBaseDelayMillis());
        if (nominal.signum() == 0) {
            return 0;
        }
        BigDecimal factor = BigDecimal.valueOf(policy.getMultiplier()).min(cap);
        int remaining = retryIndex;
        while (remaining > 0) {
            if (remaining % 2 != 0) {
                nominal = cappedProduct(nominal, factor, cap);
            }
            remaining /= 2;
            if (remaining > 0) {
                factor = cappedProduct(factor, factor, cap);
            }
        }
        BigDecimal ratio = BigDecimal.valueOf(policy.getJitterRatio());
        BigDecimal jitter = BigDecimal.ONE.subtract(ratio).add(ratio
                .multiply(BigDecimal.valueOf(2)).multiply(BigDecimal.valueOf(unitSample)));
        return nominal.multiply(jitter, PRECISION).max(BigDecimal.ZERO).min(cap)
                .setScale(0, RoundingMode.FLOOR).longValueExact();
    }

    private BigDecimal cappedProduct(BigDecimal left, BigDecimal right, BigDecimal cap) {
        // Checking the bound before multiplication also bounds precision and allocation at huge indices.
        if (left.compareTo(cap.divide(right, PRECISION)) > 0) {
            return cap;
        }
        return left.multiply(right, PRECISION).min(cap);
    }

    /** Adds milliseconds with saturation at the largest signed BIGINT timestamp. */
    public static Instant nextRetryAt(Instant now, long delayMillis) {
        Objects.requireNonNull(now, "now");
        if (delayMillis < 0) {
            throw new IllegalArgumentException("delayMillis must be nonnegative");
        }
        long epochMillis;
        try {
            epochMillis = now.toEpochMilli();
        } catch (ArithmeticException overflow) {
            return Instant.ofEpochMilli(now.isAfter(Instant.EPOCH) ? Long.MAX_VALUE : Long.MIN_VALUE);
        }
        try {
            return Instant.ofEpochMilli(Math.addExact(epochMillis, delayMillis));
        } catch (ArithmeticException overflow) {
            return Instant.ofEpochMilli(Long.MAX_VALUE);
        }
    }
}
