package dev.asteria.server;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.BindMethod;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdmissionSchedulerPropertiesTest {
    private static final String PREFIX = "asteria.scheduler.admission";

    @Test
    void bindsEnabledDefaultsAndOverrides() {
        var defaults = bind(Map.of());
        assertTrue(defaults.settings().isEnabled());
        assertEquals(0.90, defaults.getMaxRunningUtilization());
        assertEquals(0.85, defaults.getMaxQueueUtilization());
        assertEquals(Duration.ofSeconds(9), defaults.getCapacityMaxAge());

        var custom = bind(Map.of(PREFIX + ".enabled", "false", PREFIX + ".max-running-utilization", "1",
                PREFIX + ".max-queue-utilization", "0.65", PREFIX + ".capacity-max-age", "200ms"));
        assertFalse(custom.settings().isEnabled());
        assertEquals(1, custom.getMaxRunningUtilization());
        assertEquals(0.65, custom.getMaxQueueUtilization());
        assertEquals(Duration.ofMillis(200), custom.getCapacityMaxAge());
    }

    @Test
    void prefetchIsOptInAndRequiresAdmissionAndAPositiveQueueTarget() {
        assertFalse(bind(Map.of()).settings().isPrefetchEnabled());
        assertEquals(1, bind(Map.of()).settings().targetQueuedTasks());
        var custom = bind(Map.of(PREFIX + ".prefetch-enabled", "true", PREFIX + ".target-queued-tasks", "2"));
        assertTrue(custom.settings().isPrefetchEnabled());
        assertEquals(2, custom.settings().targetQueuedTasks());
        assertFalse(bind(Map.of(PREFIX + ".enabled", "false", PREFIX + ".prefetch-enabled", "true"))
                .settings().isPrefetchEnabled());
        assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".target-queued-tasks", "0")));
    }

    @Test
    void rejectsInvalidThresholdsAndCapacityAgeAtBinding() {
        for (String value : new String[]{"0", "-0.1", "1.01", "NaN", "Infinity"}) {
            assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".max-running-utilization", value)));
            assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".max-queue-utilization", value)));
        }
        for (String value : new String[]{"0ms", "-1s", "9999999999s"}) {
            assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".capacity-max-age", value)));
        }
    }

    @Test
    void boundsTheIndependentCapacityDelayBudget() {
        assertEquals(20, bind(Map.of()).getMaxDelayCount());
        assertEquals(1, bind(Map.of(PREFIX + ".max-delay-count", "1")).getMaxDelayCount());
        for (String value : new String[]{"0", "-1", "1.5", "1001"}) {
            assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".max-delay-count", value)));
        }
    }

    @Test
    void bindsBacklogLimitAndRejectsNonpositiveOrNonIntegralLimits() {
        assertEquals(4096, bind(Map.of()).getMaxDelayedTasks());
        assertEquals(129, bind(Map.of(PREFIX + ".max-delayed-tasks", "129")).getMaxDelayedTasks());
        for (String value : new String[]{"0", "-1", "1.5", "2147483648"}) {
            assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".max-delayed-tasks", value)));
        }
    }

    @Test
    void bindsDelayIntervalsAndRejectsInvalidBounds() {
        var defaults = bind(Map.of());
        assertEquals(250, defaults.delaySettings().scanIntervalMillis());
        assertEquals(64, defaults.delaySettings().batchSize());
        var custom = bind(Map.of(PREFIX + ".delay-min-interval", "5ms", PREFIX + ".delay-max-interval", "8ms",
                PREFIX + ".delay-scan-interval", "10ms", PREFIX + ".delay-batch-size", "4"));
        assertEquals(10, custom.delaySettings().scanIntervalMillis());
        assertEquals(4, custom.delaySettings().batchSize());
        assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".delay-scan-interval", "0ms")));
        assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".delay-min-interval", "2s")));
        assertThrows(RuntimeException.class, () -> bind(Map.of(PREFIX + ".delay-batch-size", "257")));
    }

    private static AdmissionSchedulerProperties bind(Map<String, String> values) {
        Binder binder = new Binder(new MapConfigurationPropertySource(values));
        return binder.bindOrCreate(PREFIX, Bindable.of(AdmissionSchedulerProperties.class)
                .withBindMethod(BindMethod.VALUE_OBJECT));
    }
}
