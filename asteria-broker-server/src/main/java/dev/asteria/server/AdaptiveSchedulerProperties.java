package dev.asteria.server;

import dev.asteria.broker.worker.selection.AdaptiveSettings;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/** Externally configured defaults for the opt-in Adaptive Worker strategy. */
@ConfigurationProperties("asteria.scheduler.adaptive")
public final class AdaptiveSchedulerProperties {
    private final AdaptiveSettings settings;
    private final double utilizationWeight;
    private final double queueWeight;
    private final double latencyWeight;
    private final double errorWeight;
    private final Duration latencyReference;
    private final Duration metricsMaxAge;

    public AdaptiveSchedulerProperties(@DefaultValue("0.35") double utilizationWeight,
                                       @DefaultValue("0.30") double queueWeight,
                                       @DefaultValue("0.25") double latencyWeight,
                                       @DefaultValue("0.10") double errorWeight,
                                       @DefaultValue("1s") Duration latencyReference,
                                       @DefaultValue("9s") Duration metricsMaxAge) {
        settings = new AdaptiveSettings(utilizationWeight, queueWeight, latencyWeight, errorWeight,
                latencyReference, metricsMaxAge);
        this.utilizationWeight = utilizationWeight;
        this.queueWeight = queueWeight;
        this.latencyWeight = latencyWeight;
        this.errorWeight = errorWeight;
        this.latencyReference = latencyReference;
        this.metricsMaxAge = metricsMaxAge;
    }

    AdaptiveSettings settings() {
        return settings;
    }

    public double getUtilizationWeight() {
        return utilizationWeight;
    }

    public double getQueueWeight() {
        return queueWeight;
    }

    public double getLatencyWeight() {
        return latencyWeight;
    }

    public double getErrorWeight() {
        return errorWeight;
    }

    public Duration getLatencyReference() {
        return latencyReference;
    }

    public Duration getMetricsMaxAge() {
        return metricsMaxAge;
    }
}
