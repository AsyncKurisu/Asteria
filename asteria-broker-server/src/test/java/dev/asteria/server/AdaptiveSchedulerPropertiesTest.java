package dev.asteria.server;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.BindMethod;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AdaptiveSchedulerPropertiesTest {
    @Test
    void bindsDefaultsAndExternalOverrides() {
        var defaults = bind(Map.of());
        assertEquals(0.35, defaults.getUtilizationWeight());
        assertEquals(0.30, defaults.getQueueWeight());
        assertEquals(0.25, defaults.getLatencyWeight());
        assertEquals(0.10, defaults.getErrorWeight());
        assertEquals(Duration.ofSeconds(1), defaults.getLatencyReference());
        assertEquals(Duration.ofSeconds(9), defaults.getMetricsMaxAge());

        var overrides = bind(Map.of("asteria.scheduler.adaptive.queue-weight", "3.0",
                "asteria.scheduler.adaptive.latency-reference", "200ms",
                "asteria.scheduler.adaptive.metrics-max-age", "5s"));
        assertEquals(3.0, overrides.getQueueWeight());
        assertEquals(Duration.ofMillis(200), overrides.getLatencyReference());
        assertEquals(Duration.ofSeconds(5), overrides.getMetricsMaxAge());
    }

    @Test
    void rejectsInvalidSettingsDuringBinding() {
        for (String invalid : new String[]{"-1", "NaN", "Infinity"}) {
            assertThrows(RuntimeException.class, () -> bind(Map.of("asteria.scheduler.adaptive.queue-weight", invalid)));
        }
        assertThrows(RuntimeException.class, () -> bind(Map.of("asteria.scheduler.adaptive.metrics-max-age", "0s")));
        assertThrows(RuntimeException.class, () -> bind(Map.of("asteria.scheduler.adaptive.latency-reference", "9999999999s")));
        assertThrows(RuntimeException.class, () -> bind(Map.of("asteria.scheduler.adaptive.utilization-weight", "0",
                "asteria.scheduler.adaptive.queue-weight", "0", "asteria.scheduler.adaptive.latency-weight", "0",
                "asteria.scheduler.adaptive.error-weight", "0")));
    }

    private static AdaptiveSchedulerProperties bind(Map<String, String> values) {
        Binder binder = new Binder(new MapConfigurationPropertySource(values));
        return binder.bindOrCreate("asteria.scheduler.adaptive", Bindable.of(AdaptiveSchedulerProperties.class)
                .withBindMethod(BindMethod.VALUE_OBJECT));
    }
}
