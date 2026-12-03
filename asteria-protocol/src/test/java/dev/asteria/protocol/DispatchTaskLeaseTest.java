package dev.asteria.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.DispatchTask;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class DispatchTaskLeaseTest {
    private static final String EXECUTION_ID = "550e8400-e29b-41d4-a716-446655440000";

    @Test
    void fullMetadataRoundTripsWithoutLosingLongPrecision() {
        ObjectNode source = leased();
        JsonNode restored = Json.tree(Json.read(Json.write(source), DispatchTask.class));
        assertEquals(source, restored);
        assertTrue(restored.get("fencingToken").isTextual());
        assertEquals(Long.toString(Long.MAX_VALUE), restored.get("fencingToken").textValue());
    }

    @Test
    void constructorPreservesExactTokenAndDefensiveParameters() {
        ObjectNode parameters = (ObjectNode) Json.read("{\"value\":1}", JsonNode.class);
        Instant expiry = Instant.parse("2026-10-29T10:00:30Z");
        DispatchTask dispatch = new DispatchTask("job", "task", EXECUTION_ID, 2, "echo", parameters,
                1000, "run", Long.toString(Long.MAX_VALUE), Long.MAX_VALUE, expiry);
        parameters.put("value", 2);
        ((ObjectNode) dispatch.getParameters()).put("value", 3);
        assertEquals(1, dispatch.getParameters().get("value").intValue());
        assertEquals(Long.toString(Long.MAX_VALUE), dispatch.getFencingToken());
        assertEquals(Long.MAX_VALUE, dispatch.getLeaseDurationMillis());
        assertEquals(expiry, dispatch.getLeaseExpireAt());
        for (String token : List.of("0", "01", "+1", " 1", "9223372036854775808")) {
            assertThrows(IllegalArgumentException.class, () -> new DispatchTask("job", "task", EXECUTION_ID,
                    2, "echo", null, 1000, "run", token, 30000L, expiry));
        }
        assertThrows(IllegalArgumentException.class, () -> new DispatchTask("job", "task", EXECUTION_ID,
                2, "echo", null, 1000, "run", "1", null, expiry));
        assertThrows(IllegalArgumentException.class, () -> new DispatchTask("job", "task", EXECUTION_ID,
                2, "echo", null, 1000, "run", "1", 0L, expiry));
    }

    @Test
    void missingAndAllNullMetadataAreRejected() {
        ObjectNode legacy = base();
        legacy.remove(List.of("fencingToken", "leaseDurationMillis", "leaseExpireAt"));
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(legacy), DispatchTask.class));
        legacy.putNull("fencingToken").putNull("leaseDurationMillis").putNull("leaseExpireAt");
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(legacy), DispatchTask.class));
    }

    @Test
    void everyPartialMetadataCombinationIsRejected() {
        String[] fields = {"fencingToken", "leaseDurationMillis", "leaseExpireAt"};
        for (int mask = 1; mask < 7; mask++) {
            ObjectNode source = leased();
            for (int index = 0; index < fields.length; index++) {
                if ((mask & (1 << index)) == 0) {
                    source.remove(fields[index]);
                }
            }
            assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(source), DispatchTask.class));
            for (String field : fields) {
                if (!source.has(field)) {
                    source.putNull(field);
                }
            }
            assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(source), DispatchTask.class));
        }
    }

    @Test
    void fencingTokenRejectsNoncanonicalAndCoercedValues() {
        for (String value : List.of("0", "-1", "+1", "01", " 1", "1 ", "", "9223372036854775808")) {
            ObjectNode source = leased().put("fencingToken", value);
            assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(source), DispatchTask.class), value);
        }
        for (String value : List.of("1", "1.0", "true")) {
            String source = Json.write(leased()).replace("\"9223372036854775807\"", value);
            assertThrows(IllegalArgumentException.class, () -> Json.read(source, DispatchTask.class), value);
        }
    }

    @Test
    void leaseDurationRejectsNonpositiveFractionalTextAndOverflowValues() {
        for (String value : List.of("0", "-1", "1.0", "1.5", "\"1\"", "true", "9223372036854775808")) {
            String source = Json.write(leased()).replace("\"leaseDurationMillis\":30000", "\"leaseDurationMillis\":" + value);
            assertThrows(IllegalArgumentException.class, () -> Json.read(source, DispatchTask.class), value);
        }
    }

    private static ObjectNode base() {
        return (ObjectNode) Json.tree(new DispatchTask("job", "task", EXECUTION_ID, 2, "echo", null, 1000, "run", "1", 30000L, java.time.Instant.now().plusSeconds(30)));
    }

    private static ObjectNode leased() {
        return base().put("fencingToken", Long.toString(Long.MAX_VALUE)).put("leaseDurationMillis", 30000L)
                .put("leaseExpireAt", "2026-10-29T10:00:30Z");
    }
}

