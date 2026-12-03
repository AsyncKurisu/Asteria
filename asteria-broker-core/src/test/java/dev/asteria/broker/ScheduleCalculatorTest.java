package dev.asteria.broker;

import dev.asteria.broker.trigger.ScheduleCalculator;
import dev.asteria.broker.trigger.ScheduleConfiguration;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ScheduleCalculatorTest {
    @Test
    void fixedRateCatchesUpOnceAndKeepsTheOriginalPhase() {
        ScheduleConfiguration config = new ScheduleConfiguration("FIXED_RATE", null, 1000L, "UTC", 0L);
        Instant first = Instant.parse("2026-10-10T00:00:00Z");

        ScheduleCalculator.Window window = ScheduleCalculator.calculate(config, first,
                first.plusMillis(5500), first.plusMillis(8500), 16);

        assertEquals(java.util.List.of(first.plusSeconds(5), first.plusSeconds(6), first.plusSeconds(7), first.plusSeconds(8)),
                window.getFireTimes());
        assertEquals(first.plusSeconds(9), window.getNextFireTime());
    }

    @Test
    void fixedDelayDoesNotAdvanceUntilItsOccurrenceCompletes() {
        ScheduleConfiguration config = new ScheduleConfiguration("FIXED_DELAY", null, 3000L, "UTC", 0L);
        Instant due = Instant.parse("2026-10-10T00:00:01Z");

        ScheduleCalculator.Window window = ScheduleCalculator.calculate(config, due, due, due.plusSeconds(20), 16);

        assertEquals(java.util.List.of(due), window.getFireTimes());
        assertEquals(due, window.getNextFireTime());
    }

    @Test
    void cronSkipsMissedHistoryAndFillsFutureWindow() {
        ScheduleConfiguration config = new ScheduleConfiguration("CRON", "0 * * * * *", null, "UTC", 0L);
        Instant old = Instant.parse("2026-10-10T00:00:00Z");
        Instant now = old.plusSeconds(65);

        ScheduleCalculator.Window window = ScheduleCalculator.calculate(config, old, now, now.plusSeconds(120), 16);

        assertEquals(java.util.List.of(now.plusSeconds(55), now.plusSeconds(115)), window.getFireTimes());
        assertEquals(now.plusSeconds(175), window.getNextFireTime());
    }

    @Test
    void staleSparseCronAdvancesEvenWhenTheNextTimeIsOutsideTheWindow() {
        ScheduleConfiguration config = new ScheduleConfiguration("CRON", "0 9 * * *", null, "UTC", 0L);
        Instant old = Instant.parse("2026-10-01T09:00:00Z");
        Instant now = Instant.parse("2026-10-10T10:00:00Z");

        ScheduleCalculator.Window window = ScheduleCalculator.calculate(config, old, now, now.plusSeconds(10), 16);

        assertEquals(java.util.List.of(), window.getFireTimes());
        assertEquals(Instant.parse("2026-10-11T09:00:00Z"), window.getNextFireTime());
    }
}
