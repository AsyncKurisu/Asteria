package dev.asteria.broker.trigger;

import dev.asteria.common.time.Times;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** Calculates bounded future Occurrence windows for published schedules. */
public final class ScheduleCalculator {
    private ScheduleCalculator() {
    }

    public static Window calculate(ScheduleConfiguration configuration, Instant nextFireTime,
                                   Instant now, Instant windowEnd, int maxOccurrences) {
        Objects.requireNonNull(configuration, "Schedule configuration required").validate();
        Objects.requireNonNull(now, "Current time required");
        Objects.requireNonNull(windowEnd, "Window end required");
        if (maxOccurrences < 1 || windowEnd.isBefore(now)) {
            throw new IllegalArgumentException("Positive occurrence limit and non-negative window required");
        }
        if ("MANUAL".equals(configuration.getType())) {
            return new Window(List.of(), null);
        }
        Instant next = Objects.requireNonNull(nextFireTime, "Next fire time required");
        List<Instant> fireTimes = new ArrayList<>();
        switch (configuration.getType()) {
            case "CRON" -> calculateCron(configuration, next, now, windowEnd, maxOccurrences, fireTimes);
            case "FIXED_RATE" -> calculateFixedRate(configuration, next, now, windowEnd, maxOccurrences, fireTimes);
            case "FIXED_DELAY" -> {
                if (!next.isAfter(windowEnd)) {
                    fireTimes.add(next);
                }
            }
            default -> throw new IllegalArgumentException("Unsupported schedule type: " + configuration.getType());
        }
        Instant advanced = next;
        if (!"FIXED_DELAY".equals(configuration.getType())) {
            if (!fireTimes.isEmpty()) {
                advanced = nextAfter(configuration, fireTimes.get(fireTimes.size() - 1));
            } else if ("CRON".equals(configuration.getType()) && next.isBefore(now)) {
                advanced = Times.nextCronExecution(configuration.getNormalizedCron(), now,
                        ZoneId.of(configuration.getTimeZone()));
            }
        }
        return new Window(fireTimes, advanced);
    }

    private static void calculateFixedRate(ScheduleConfiguration configuration, Instant next,
                                           Instant now, Instant end, int limit, List<Instant> fireTimes) {
        Duration interval = configuration.getInterval();
        Instant candidate = next;
        if (candidate.isBefore(now)) {
            long overdueIntervals = Duration.between(candidate, now).toMillis() / interval.toMillis();
            candidate = candidate.plus(interval.multipliedBy(overdueIntervals));
        }
        while (!candidate.isAfter(end) && fireTimes.size() < limit) {
            fireTimes.add(candidate);
            candidate = candidate.plus(interval);
        }
    }

    private static void calculateCron(ScheduleConfiguration configuration, Instant next,
                                      Instant now, Instant end, int limit, List<Instant> fireTimes) {
        ZoneId zone = ZoneId.of(configuration.getTimeZone());
        Instant candidate = next.isBefore(now)
                ? Times.nextCronExecution(configuration.getNormalizedCron(), now, zone)
                : next;
        while (!candidate.isAfter(end) && fireTimes.size() < limit) {
            fireTimes.add(candidate);
            candidate = Times.nextCronExecution(configuration.getNormalizedCron(), candidate, zone);
        }
    }

    private static Instant nextAfter(ScheduleConfiguration configuration, Instant fireTime) {
        if ("CRON".equals(configuration.getType())) {
            return Times.nextCronExecution(configuration.getNormalizedCron(), fireTime,
                    ZoneId.of(configuration.getTimeZone()));
        }
        return fireTime.plus(configuration.getInterval());
    }

    /** Immutable result containing generated trigger times and the first unmaterialized time. */
    public static final class Window {
        private final List<Instant> fireTimes;
        private final Instant nextFireTime;

        public Window(List<Instant> fireTimes, Instant nextFireTime) {
            this.fireTimes = Collections.unmodifiableList(new ArrayList<>(fireTimes));
            this.nextFireTime = nextFireTime;
        }

        public List<Instant> getFireTimes() {
            return fireTimes;
        }

        public Instant getNextFireTime() {
            return nextFireTime;
        }
    }
}
