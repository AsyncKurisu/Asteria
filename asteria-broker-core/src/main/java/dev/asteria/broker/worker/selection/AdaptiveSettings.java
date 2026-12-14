package dev.asteria.broker.worker.selection;

import java.time.Duration;

/** Validated Broker-local weights and time limits for the adaptive strategy. */
public final class AdaptiveSettings {
    private final double utilizationWeight;
    private final double queueWeight;
    private final double latencyWeight;
    private final double errorWeight;
    private final double latencyReferenceMillis;
    private final long metricsMaxAgeNanos;

    public AdaptiveSettings(double utilizationWeight, double queueWeight, double latencyWeight, double errorWeight,
                            Duration latencyReference, Duration metricsMaxAge) {
        double maxWeight = Math.max(Math.max(utilizationWeight, queueWeight), Math.max(latencyWeight, errorWeight));
        if (!validWeight(utilizationWeight) || !validWeight(queueWeight) || !validWeight(latencyWeight)
                || !validWeight(errorWeight) || maxWeight <= 0) {
            throw new IllegalArgumentException("Adaptive weights must be finite and nonnegative, with at least one positive weight");
        }
        double scaledTotal = utilizationWeight / maxWeight + queueWeight / maxWeight
                + latencyWeight / maxWeight + errorWeight / maxWeight;
        this.utilizationWeight = utilizationWeight / maxWeight / scaledTotal;
        this.queueWeight = queueWeight / maxWeight / scaledTotal;
        this.latencyWeight = latencyWeight / maxWeight / scaledTotal;
        this.errorWeight = errorWeight / maxWeight / scaledTotal;
        latencyReferenceMillis = positiveNanos(latencyReference, "latency-reference") / 1_000_000.0;
        metricsMaxAgeNanos = positiveNanos(metricsMaxAge, "metrics-max-age");
    }

    public static AdaptiveSettings defaults() {
        return new AdaptiveSettings(0.35, 0.30, 0.25, 0.10, Duration.ofSeconds(1), Duration.ofSeconds(9));
    }

    private static boolean validWeight(double weight) {
        return Double.isFinite(weight) && weight >= 0;
    }

    private static long positiveNanos(Duration duration, String property) {
        if (duration == null || duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException("Adaptive " + property + " must be positive");
        }
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Adaptive " + property + " exceeds nanosecond range", overflow);
        }
    }

    long metricsMaxAgeNanos() {
        return metricsMaxAgeNanos;
    }

    double latencyReferenceMillis() {
        return latencyReferenceMillis;
    }

    double score(double utilization, double queue, double latency, double errorRate) {
        return utilizationWeight * utilization + queueWeight * queue
                + latencyWeight * latency + errorWeight * errorRate;
    }
}
