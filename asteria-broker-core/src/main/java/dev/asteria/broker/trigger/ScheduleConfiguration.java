package dev.asteria.broker.trigger;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import dev.asteria.common.time.Times;

import java.time.Duration;
import java.time.ZoneId;
import java.util.Locale;
import java.util.Set;

/** Published trigger timing configuration. Incomplete values are retained until publication validation. */
public final class ScheduleConfiguration {
    private static final Set<String> TYPES = Set.of("MANUAL", "CRON", "FIXED_RATE", "FIXED_DELAY");

    private final String type;
    private final String cron;
    private final Long intervalMillis;
    private final String timeZone;
    private final Long initialDelayMillis;

    @JsonCreator
    public ScheduleConfiguration(@JsonProperty("type") String type,
                                 @JsonProperty("cron") String cron,
                                 @JsonProperty("intervalMillis") Long intervalMillis,
                                 @JsonProperty("timeZone") String timeZone,
                                 @JsonProperty("initialDelayMillis") Long initialDelayMillis) {
        this.type = type == null ? "MANUAL" : type.toUpperCase(Locale.ROOT);
        this.cron = cron;
        this.intervalMillis = intervalMillis;
        this.timeZone = timeZone == null || timeZone.isBlank() ? "UTC" : timeZone;
        this.initialDelayMillis = initialDelayMillis == null ? 0L : initialDelayMillis;
    }

    /** Validates the configuration at publication time. */
    public void validate() {
        if (!TYPES.contains(type)) {
            throw new IllegalArgumentException("Unsupported schedule type: " + type);
        }
        try {
            ZoneId.of(timeZone);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("Invalid IANA time zone: " + timeZone, invalid);
        }
        if (initialDelayMillis < 0) {
            throw new IllegalArgumentException("Initial delay must not be negative");
        }
        if (("FIXED_RATE".equals(type) || "FIXED_DELAY".equals(type))
                && (intervalMillis == null || intervalMillis <= 0)) {
            throw new IllegalArgumentException("Fixed schedule interval must be positive");
        }
        if ("CRON".equals(type)) {
            Times.normalizeCron(cron);
        }
        if ("MANUAL".equals(type) && (cron != null || intervalMillis != null)) {
            throw new IllegalArgumentException("Manual schedules cannot contain cron or interval values");
        }
    }

    public Duration getInterval() {
        return intervalMillis == null ? null : Duration.ofMillis(intervalMillis);
    }

    public String getType() {
        return type;
    }

    public String getCron() {
        return cron;
    }

    public Long getIntervalMillis() {
        return intervalMillis;
    }

    public String getTimeZone() {
        return timeZone;
    }

    public Long getInitialDelayMillis() {
        return initialDelayMillis;
    }

    public String getNormalizedCron() {
        return "CRON".equals(type) ? Times.normalizeCron(cron) : null;
    }
}
