package dev.asteria.test;

import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/** A scenario failure must retain its raw proof and never become a successful matrix record. */
class BrokerHaMetricsE2ETest {
    @Test
    void failureBeforeSuccessPreservesRawEvidenceAndFailureStateBeforeFixtureCleanup() throws Exception {
        String schema;
        IllegalStateException expected = new IllegalStateException("deliberate test-facility failure");
        try (ClusterFixture fixture = new ClusterFixture(2)) {
            schema = fixture.schema;
            try {
                try (BrokerHaMetrics metrics = new BrokerHaMetrics(fixture,
                        "BrokerHaMetricsE2ETest.failureBeforeSuccessPreservesRawEvidenceAndFailureStateBeforeFixtureCleanup",
                        "failure-preservation-contract")) {
                    metrics.bucket(fixture.buckets.buckets().get(0));
                    metrics.fault(() -> {
                        throw expected;
                    });
                    fail("The injected facility exception must escape");
                }
            } catch (IllegalStateException actual) {
                assertSame(expected, actual);
            }
            Path directory = Path.of("target", "phase4-ha", BrokerHaMetrics.RUN_ID, schema);
            var outcome = Json.tree(Json.read(Files.readString(directory.resolve("failure-preservation-contract.json")), Object.class));
            assertEquals("FAIL", outcome.path("outcome").asText());
            assertEquals(BrokerHaMetrics.RUN_ID, outcome.path("runId").asText());
            var raw = Json.tree(Json.read(Files.readString(directory.resolve("raw.json")), Object.class));
            assertEquals(64, raw.path("ast_buckets").size());
            assertTrue(raw.path("fault").path("endNanos").asLong() >= raw.path("fault").path("beginNanos").asLong());
            assertEquals(1, fixture.jdbc.queryForObject("SELECT 1", Integer.class), "Capture occurs before schema cleanup");
        }
    }
}
