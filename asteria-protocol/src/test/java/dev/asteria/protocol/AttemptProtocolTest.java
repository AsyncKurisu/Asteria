package dev.asteria.protocol;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.*;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AttemptProtocolTest {
    private static final String EXECUTION_ID = "550e8400-e29b-41d4-a716-446655440000";
    private static final String IDENTITY = "\"taskId\":\"t\",\"executionId\":\"" + EXECUTION_ID
            + "\",\"attemptNo\":2,\"fencingToken\":\"1\",\"leaseDurationMillis\":30000,\"leaseExpireAt\":\"2026-10-29T10:00:30Z\"";

    private static List<Class<? extends Payload>> types() {
        return List.of(DispatchTask.class, TaskStarted.class, TaskSuccess.class, TaskFailed.class,
                CancelTask.class, TaskStopped.class, DispatchAck.class, CancelResult.class, ReportAck.class);
    }

    private static ObjectNode validPayload() {
        return (ObjectNode) Json.tree(Json.read("{" + IDENTITY
                + ",\"jobId\":\"j\",\"workerId\":\"w\",\"executorName\":\"handler\","
                + "\"timeoutMillis\":1000,\"reportedAt\":\"2026-10-08T12:00:00Z\","
                + "\"errorMessage\":\"failed\",\"executionStopped\":true,\"reason\":\"TIMEOUT\","
                + "\"accepted\":true,\"status\":\"ACCEPTED\",\"disposition\":\"APPLIED\"}",
                com.fasterxml.jackson.databind.JsonNode.class));
    }

    @Test
    void allTaskPayloadsPreserveAttemptIdentity() {
        for (Class<? extends Payload> type : types()) {
            var restored = Json.tree(Json.read(Json.write(validPayload()), type));
            assertEquals(EXECUTION_ID, restored.path("executionId").asText(), type.getSimpleName());
            assertEquals(2, restored.path("attemptNo").asInt(), type.getSimpleName());
        }
    }

    @Test
    void missingInvalidAndNoncanonicalIdentitiesAreRejected() {
        for (Class<? extends Payload> type : types()) {
            for (String field : List.of("taskId", "executionId", "attemptNo", "fencingToken")) {
                ObjectNode missing = validPayload();
                missing.remove(field);
                assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(missing), type),
                        type.getSimpleName() + " missing " + field);
                missing.putNull(field);
                assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(missing), type));
            }
            for (String invalid : List.of("", "t", "1-1-1-1-1", EXECUTION_ID.toUpperCase())) {
                ObjectNode payload = validPayload().put("executionId", invalid);
                assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(payload), type));
            }
            for (int invalid : List.of(0, -1)) {
                ObjectNode payload = validPayload().put("attemptNo", invalid);
                assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(payload), type));
            }
        }
    }

    @Test
    void attemptNumberCannotBeCoercedFromNonIntegerJson() {
        for (Class<? extends Payload> type : types()) {
            for (String value : List.of("1.5", "2147483648", "\"1\"", "true")) {
                String json = Json.write(validPayload()).replace("\"attemptNo\":2", "\"attemptNo\":" + value);
                assertThrows(IllegalArgumentException.class, () -> Json.read(json, type),
                        type.getSimpleName() + " invalid attempt number " + value);
            }
        }
    }

    @Test
    void fencingTokensMustBeCanonicalPositiveDecimalStrings() {
        for (Class<? extends Payload> type : types()) {
            for (String value : List.of("0", "01", "-1", "9223372036854775808")) {
                ObjectNode payload = validPayload().put("fencingToken", value);
                assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(payload), type),
                        type.getSimpleName() + " token " + value);
            }
            ObjectNode numeric = validPayload().put("fencingToken", 1);
            assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(numeric), type));
        }
    }

    @Test
    void acknowledgementDispositionIsRequiredAndControlsAcceptance() {
        for (ReportDisposition disposition : ReportDisposition.values()) {
            ReportAck ack = new ReportAck("t", EXECUTION_ID, 1, "1", disposition, null);
            assertEquals(disposition != ReportDisposition.REJECTED, ack.isAccepted());
            assertEquals(disposition, Json.read(Json.write(ack), ReportAck.class).getDisposition());
        }
        ObjectNode missing = validPayload();
        missing.remove("disposition");
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(missing), ReportAck.class));
        missing.putNull("disposition");
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(missing), ReportAck.class));
    }

    @Test
    void versionThreeRejectsOlderVersions() {
        assertEquals(3, ProtocolMessage.CURRENT_VERSION);
        assertThrows(IllegalArgumentException.class, () -> new ProtocolMessage(1, MessageType.HEARTBEAT_ACK,
                1, new HeartbeatAck(true, null)));
        assertThrows(IllegalArgumentException.class, () -> new ProtocolMessage(2, MessageType.HEARTBEAT_ACK,
                1, new HeartbeatAck(true, null)));
        assertEquals(15, MessageType.values().length);
    }
}
