package dev.asteria.storage;

import java.time.Instant;

/** Immutable persistence snapshot consumed by the Broker schedule scanner. */
public final class ScheduleData {
    private final String id;
    private final String triggerId;
    private final int revision;
    private final String type;
    private final String cron;
    private final String timeZone;
    private final Long intervalMillis;
    private final long initialDelayMillis;
    private final boolean enabled;
    private final Instant nextFireTime;
    private final BucketWriteScope scope;

    public ScheduleData(String id, String triggerId, int revision, String type, String cron, String timeZone,
                        Long intervalMillis, long initialDelayMillis, boolean enabled, Instant nextFireTime) {
        this(id, triggerId, revision, type, cron, timeZone, intervalMillis, initialDelayMillis, enabled, nextFireTime, null);
    }

    public ScheduleData(String id, String triggerId, int revision, String type, String cron, String timeZone,
                        Long intervalMillis, long initialDelayMillis, boolean enabled, Instant nextFireTime,
                        BucketWriteScope scope) {
        this.id = id;
        this.triggerId = triggerId;
        this.revision = revision;
        this.type = type;
        this.cron = cron;
        this.timeZone = timeZone;
        this.intervalMillis = intervalMillis;
        this.initialDelayMillis = initialDelayMillis;
        this.enabled = enabled;
        this.nextFireTime = nextFireTime;
        this.scope = scope;
    }

    @com.fasterxml.jackson.annotation.JsonIgnore
    public BucketWriteScope getScope() {
        return scope;
    }

    public String getId() {
        return id;
    }

    public String getTriggerId() {
        return triggerId;
    }

    public int getRevision() {
        return revision;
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

    public boolean isEnabled() {
        return enabled;
    }

    public Instant getNextFireTime() {
        return nextFireTime;
    }
}
