package dev.asteria.worker.spring;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLeasePropertiesTest {
    @Test
    void defaultsAndExplicitRatioRemainCompatibleWithExistingConstructor() {
        var old = new WorkerProperties("app", "worker", "localhost", 0, List.of("localhost:1"), Map.of(),
                1, 1, Duration.ofSeconds(3), Duration.ofSeconds(3), Duration.ofSeconds(3),
                5, Duration.ofSeconds(1));
        assertEquals(1.0 / 3.0, old.getLeaseRenewRatio());
        assertEquals(0.25, configured(0.25).getLeaseRenewRatio());
    }

    @Test
    void rejectsNonfiniteAndBoundaryRatios() {
        for (double ratio : new double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                -0.1, 0, 1, 1.1}) {
            assertThrows(IllegalArgumentException.class, () -> configured(ratio));
        }
    }

    private WorkerProperties configured(double ratio) {
        return new WorkerProperties("app", "worker", "localhost", 0, List.of("localhost:1"), Map.of(),
                1, 1, Duration.ofSeconds(3), Duration.ofSeconds(3), Duration.ofSeconds(3),
                5, Duration.ofSeconds(1), ratio);
    }
}
