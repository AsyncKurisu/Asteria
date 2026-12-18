package dev.asteria.common.metrics;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.*;

class ExperimentTraceTest {
    @Test
    void explicitOptInAndBoundedSeal(@TempDir Path temp) throws Exception {
        try (var telemetry = Telemetry.open(true, "b1", key -> null)) {
            assertNull(telemetry.experiment());
        }
        var properties = Map.of("asteria.metrics.enabled", "true", "asteria.metrics.port", "0",
                "asteria.experiment.directory", temp.toString(), "asteria.experiment.max-mib", "1");
        long tick = System.nanoTime();
        try (var telemetry = Telemetry.open(false, "worker", properties::get)) {
            telemetry.experiment().emit("worker", tick, "run", "execution", "task", 1, "1");
            telemetry.experiment().emit("overflow", tick, "x".repeat(1048576));
        }
        var node = temp.resolve("worker");
        JsonNode seal = Json.read(Files.readAllBytes(node.resolve("seal.json")), JsonNode.class);
        assertEquals(1, seal.get("lost").longValue());
        assertEquals(1, seal.get("rows").longValue());
        try (var input = new BufferedReader(new InputStreamReader(new GZIPInputStream(
                Files.newInputStream(node.resolve("events-00001.jsonl.gz")))))) {
            var row = Json.read(input.readLine(), JsonNode.class);
            assertEquals(tick, row.get(2).longValue());
            assertEquals("execution", row.get(3).get(1).asText());
            assertNull(input.readLine());
        }
        assertThrows(IllegalStateException.class, () -> Telemetry.open(false, "worker", properties::get));
    }
}
