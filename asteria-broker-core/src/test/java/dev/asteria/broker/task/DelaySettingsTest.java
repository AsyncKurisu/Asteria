package dev.asteria.broker.task;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DelaySettingsTest {
    @Test
    void jitterIncludesBothBoundsAndSupportsFixedIntervals() {
        DelaySettings defaults = DelaySettings.defaults();
        assertEquals(Duration.ofMillis(250), defaults.nextDelay(bound -> 0));
        assertEquals(Duration.ofSeconds(1), defaults.nextDelay(bound -> bound - 1));
        assertEquals(250, defaults.scanIntervalMillis());
        assertEquals(64, defaults.batchSize());
        var fixed = new DelaySettings(Duration.ofMillis(75), Duration.ofMillis(75), Duration.ofMillis(10), 1);
        assertEquals(Duration.ofMillis(75), fixed.nextDelay(bound -> 0));
    }

    @Test
    void graduatedDelayIncludesBothBoundsAndSaturatesWithinConfiguredRange() {
        var settings = new DelaySettings(Duration.ofMillis(25), Duration.ofSeconds(1), Duration.ofMillis(40), 64);
        var bounds = new int[][]{{25, 75}, {50, 150}, {100, 250}, {200, 500}, {250, 1000}};
        for (int count = 0; count < bounds.length; count++) {
            assertEquals(bounds[count][0], settings.graduatedDelay(count, bound -> 0).toMillis());
            assertEquals(bounds[count][1], settings.graduatedDelay(count, bound -> bound - 1).toMillis());
        }
        assertEquals(1000, settings.graduatedDelay(Long.MAX_VALUE, bound -> bound - 1).toMillis());
        var fixed = Duration.ofMillis(Long.MAX_VALUE);
        var large = new DelaySettings(fixed, fixed, Duration.ofMillis(10), 1);
        assertEquals(fixed, large.graduatedDelay(3, bound -> bound - 1));
    }

    @Test
    void seededIntervalsRepeatWithinBounds() {
        DelaySettings settings = DelaySettings.defaults();
        var first = new Random(19);
        var second = new Random(19);
        for (int i = 0; i < 32; i++) {
            Duration delay = settings.nextDelay(first::nextLong);
            assertEquals(delay, settings.nextDelay(second::nextLong));
            assertTrue(delay.toMillis() >= 250 && delay.toMillis() <= 1000);
        }
    }

    @Test
    void rejectsInvalidIntervalsAndBatchSizesAndHandlesTheLongBound() {
        Duration ms = Duration.ofMillis(1);
        assertThrows(IllegalArgumentException.class, () -> new DelaySettings(Duration.ZERO, ms, ms, 1));
        assertThrows(IllegalArgumentException.class, () -> new DelaySettings(ms, ms, Duration.ofNanos(1), 1));
        assertThrows(IllegalArgumentException.class, () -> new DelaySettings(ms, Duration.ZERO, ms, 1));
        assertThrows(IllegalArgumentException.class, () -> new DelaySettings(ms.multipliedBy(2), ms, ms, 1));
        assertThrows(IllegalArgumentException.class, () -> new DelaySettings(ms, ms, ms, 257));
        assertThrows(IllegalArgumentException.class, () -> new DelaySettings(ms, ms, ms, 0));
        assertThrows(IllegalArgumentException.class, () -> new DelaySettings(ms, Duration.ofSeconds(Long.MAX_VALUE), ms, 1));
        var large = new DelaySettings(ms, Duration.ofMillis(Long.MAX_VALUE), ms, 1);
        assertEquals(Duration.ofMillis(Long.MAX_VALUE), large.nextDelay(bound -> bound - 1));
    }
}
