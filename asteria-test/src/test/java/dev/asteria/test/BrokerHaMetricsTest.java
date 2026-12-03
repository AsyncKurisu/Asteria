package dev.asteria.test;

import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/** Measurement contracts are independent of HA timings or a particular JVM/database clock offset. */
class BrokerHaMetricsTest {
    @Test
    void missingRequiredEvidenceFailsButExplicitNonapplicabilityIsNullWithReason() {
        assertThrows(AssertionError.class, () -> duration(null, null, null));
        Map<?, ?> metric = duration(null, null, "The short pause kept its original grant; no takeover occurred");
        assertNull(metric.get("valueMillis"));
        assertTrue(metric.get("reason").toString().contains("short pause"));
    }

    @Test
    void negativeDurationCannotBeHiddenAsZeroAndZeroIsARealMeasurement() {
        assertThrows(AssertionError.class, () -> duration(12L, 11L, null));
        assertEquals(0L, duration(12L, 12L, null).get("valueMillis"));
        assertEquals(4L, duration(12L, 16L, null).get("valueMillis"));
    }

    @Test
    void currentInvocationAndUniqueScenariosAreRequiredWithoutAGlobalTenCaseCounter() {
        Map<String, Object> first = Map.of("runId", "fresh", "scenario", "kill", "outcome", "PASS");
        inventory(List.of(first), "fresh", Set.of("kill"));
        assertThrows(AssertionError.class, () -> inventory(List.of(first), "other", Set.of("kill")));
        assertThrows(AssertionError.class, () -> inventory(List.of(first, first), "fresh", Set.of("kill")));
        assertThrows(AssertionError.class, () -> inventory(List.of(first), "fresh", Set.of("kill", "restart")));
        assertThrows(AssertionError.class, () -> inventory(List.of(Map.of("runId", "fresh", "scenario", "kill",
                "outcome", "FAIL")), "fresh", Set.of("kill")));
    }

    @Test
    void artifactSerializationRetainsExplicitNullInsteadOfOmittingTheMetric() throws Exception {
        String json = BrokerHaMetrics.evidenceJson(duration(null, null, "No takeover"));
        assertTrue(json.contains("\"valueMillis\":null"));
        assertTrue(json.contains("No takeover"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> duration(Long start, Long end, String reason) {
        return (Map<String, Object>) invoke("duration", new Class<?>[] {Long.class, Long.class, String.class},
                start, end, reason);
    }

    private static void inventory(List<Map<String, Object>> records, String runId, Set<String> expected) {
        invoke("validateInventory", new Class<?>[] {List.class, String.class, Set.class}, records, runId, expected);
    }

    private static Object invoke(String name, Class<?>[] arguments, Object... values) {
        try {
            return Class.forName("dev.asteria.test.BrokerHaMetrics").getDeclaredMethod(name, arguments)
                    .invoke(null, values);
        } catch (InvocationTargetException failure) {
            if (failure.getCause() instanceof AssertionError assertion) {
                throw assertion;
            }
            throw new AssertionError(failure.getCause());
        } catch (ReflectiveOperationException missingFacility) {
            throw new AssertionError("Missing test-only Broker HA metric contract: " + name, missingFacility);
        }
    }
}
