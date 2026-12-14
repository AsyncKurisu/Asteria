package dev.asteria.broker.worker.selection;

import java.time.Duration;

/** Broker-local thresholds for admitting new physical attempts. */
public final class AdmissionSettings {
    private final boolean enabled;
    private final double maxRunningUtilization;
    private final double maxQueueUtilization;
    private final long capacityMaxAgeNanos;

    public AdmissionSettings(boolean enabled, double maxRunningUtilization, double maxQueueUtilization,
                             Duration capacityMaxAge) {
        this.enabled = enabled;
        this.maxRunningUtilization = utilization(maxRunningUtilization, "max-running-utilization");
        this.maxQueueUtilization = utilization(maxQueueUtilization, "max-queue-utilization");
        if (capacityMaxAge == null || capacityMaxAge.isZero() || capacityMaxAge.isNegative()) {
            throw new IllegalArgumentException("capacity-max-age must be positive");
        }
        try {
            capacityMaxAgeNanos = capacityMaxAge.toNanos();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("capacity-max-age exceeds the nanosecond range", overflow);
        }
    }

    public static AdmissionSettings defaults() {
        return new AdmissionSettings(true, 0.90, 0.85, Duration.ofSeconds(9));
    }

    public boolean isEnabled() {
        return enabled;
    }

    double maxRunningUtilization() {
        return maxRunningUtilization;
    }

    double maxQueueUtilization() {
        return maxQueueUtilization;
    }

    long capacityMaxAgeNanos() {
        return capacityMaxAgeNanos;
    }

    private static double utilization(double threshold, String property) {
        if (!Double.isFinite(threshold) || threshold <= 0 || threshold > 1) {
            throw new IllegalArgumentException(property + " must be in (0, 1]");
        }
        return threshold;
    }
}
