package dev.asteria.common.time;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TimesTest {
    @Test
    void normalizesFiveFieldCronByAddingSecondZero() {
        assertEquals("0 */5 * * * *", Times.normalizeCron("*/5 * * * *"));
    }

    @Test
    void acceptsSixFieldCronAndCalculatesInConfiguredZone() {
        Instant after = Instant.parse("2026-10-10T00:00:00Z");

        Instant next = Times.nextCronExecution("0 0 9 * * *", after, ZoneId.of("Asia/Shanghai"));

        assertEquals(Instant.parse("2026-10-10T01:00:00Z"), next);
    }

    @Test
    void fiveFieldCronCalculatesWithZeroSeconds() {
        Instant after = Instant.parse("2026-10-10T00:00:00Z");

        Instant next = Times.nextCronExecution("0 9 * * *", after, ZoneId.of("Asia/Shanghai"));

        assertEquals(Instant.parse("2026-10-10T01:00:00Z"), next);
    }

    @Test
    void cronCalculationUsesTheZoneTransitionRules() {
        Instant after = Instant.parse("2026-03-08T06:59:59Z");

        Instant next = Times.nextCronExecution("0 30 2 * * *", after, ZoneId.of("America/New_York"));

        assertEquals(Instant.parse("2026-03-09T06:30:00Z"), next);
    }
}
