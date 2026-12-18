package dev.asteria.server;

import dev.asteria.broker.task.DelaySettings;
import dev.asteria.broker.worker.selection.AdmissionSettings;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/** Broker-local limits for starting a physical TaskAttempt. */
@ConfigurationProperties("asteria.scheduler.admission")
public final class AdmissionSchedulerProperties {
    private final AdmissionSettings settings;
    private final DelaySettings delaySettings;
    private final double maxRunningUtilization;
    private final double maxQueueUtilization;
    private final Duration capacityMaxAge;
    private final int maxDelayedTasks;
    private final int maxDelayCount;

    public AdmissionSchedulerProperties(@DefaultValue("true") boolean enabled,
                                        @DefaultValue("0.90") double maxRunningUtilization,
                                        @DefaultValue("0.85") double maxQueueUtilization,
                                        @DefaultValue("9s") Duration capacityMaxAge,
                                        @DefaultValue("250ms") Duration delayMinInterval,
                                        @DefaultValue("1s") Duration delayMaxInterval,
                                        @DefaultValue("250ms") Duration delayScanInterval,
                                        @DefaultValue("64") int delayBatchSize,
                                        @DefaultValue("4096") int maxDelayedTasks,
                                        @DefaultValue("20") int maxDelayCount,
                                        @DefaultValue("false") boolean prefetchEnabled,
                                        @DefaultValue("1") int targetQueuedTasks) {
        if (maxDelayedTasks < 1) {
            throw new IllegalArgumentException("max-delayed-tasks must be positive");
        }
        if (maxDelayCount < 1 || maxDelayCount > 1000) {
            throw new IllegalArgumentException("max-delay-count must be in [1, 1000]");
        }
        settings = new AdmissionSettings(enabled, maxRunningUtilization, maxQueueUtilization, capacityMaxAge,
                prefetchEnabled, targetQueuedTasks);
        delaySettings = new DelaySettings(delayMinInterval, delayMaxInterval, delayScanInterval, delayBatchSize);
        this.maxRunningUtilization = maxRunningUtilization;
        this.maxQueueUtilization = maxQueueUtilization;
        this.capacityMaxAge = capacityMaxAge;
        this.maxDelayedTasks = maxDelayedTasks;
        this.maxDelayCount = maxDelayCount;
    }

    AdmissionSettings settings() {
        return settings;
    }

    DelaySettings delaySettings() {
        return delaySettings;
    }

    public double getMaxRunningUtilization() {
        return maxRunningUtilization;
    }

    public double getMaxQueueUtilization() {
        return maxQueueUtilization;
    }

    public Duration getCapacityMaxAge() {
        return capacityMaxAge;
    }

    public int getMaxDelayedTasks() {
        return maxDelayedTasks;
    }

    public int getMaxDelayCount() {
        return maxDelayCount;
    }
}
