package dev.asteria.storage;

import java.time.Instant;

/** Validated schedule values supplied by the Broker during Trigger publication. */
public final class ScheduleDefinition {
    private final String type;
    private final String cron;
    private final String timeZone;
    private final Long intervalMillis;
    private final long initialDelayMillis;
    private final Instant nextFireTime;

    public ScheduleDefinition(String type, String cron, String timeZone, Long intervalMillis,
                              long initialDelayMillis, Instant nextFireTime) {
        this.type = type;
        this.cron = cron;
        this.timeZone = timeZone;
        this.intervalMillis = intervalMillis;
        this.initialDelayMillis = initialDelayMillis;
        this.nextFireTime = nextFireTime;
    }

    public String getType() {
        return type;
    }

    public String getCron() {
        return cron;
    }

    public String getTimeZone() {
        return timeZone;
    }

    public Long getIntervalMillis() {
        return intervalMillis;
    }

    public long getInitialDelayMillis() {
        return initialDelayMillis;
    }

    public Instant getNextFireTime() {
        return nextFireTime;
    }
}
