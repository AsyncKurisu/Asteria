package dev.asteria.worker.spring;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorkerPropertiesTest {
    @Test
    void reportRetryDefaultsAndCustomValuesAreAvailable() {
        WorkerProperties defaults = properties(5, Duration.ofSeconds(1));
        WorkerProperties configured = properties(3, Duration.ofMillis(250));

        assertEquals(5, defaults.getReportMaxAttempts());
        assertEquals(Duration.ofSeconds(1), defaults.getReportRetryInterval());
        assertEquals(3, configured.getReportMaxAttempts());
        assertEquals(Duration.ofMillis(250), configured.getReportRetryInterval());
    }

    @Test
    void reportRetryRequiresPositiveAttemptsAndNonnegativeInterval() {
        assertThrows(IllegalArgumentException.class, () -> properties(0, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> properties(1, Duration.ofMillis(-1)));
    }

    private static WorkerProperties properties(int attempts, Duration interval) {
        return new WorkerProperties("orders", "worker-1", "localhost", 0, List.of("localhost:9081"),
                Map.of(), 4, 4, Duration.ofSeconds(3), Duration.ofSeconds(3), Duration.ofSeconds(3),
                attempts, interval);
    }
}
