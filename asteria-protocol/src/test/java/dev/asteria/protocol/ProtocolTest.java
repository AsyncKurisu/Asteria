package dev.asteria.protocol;

import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class ProtocolTest {
    @Test
    void protocolUsesOrdinaryClasses() {
        assertFalse(ProtocolMessage.class.isRecord());
        for (MessageType type : MessageType.values()) {
            assertFalse(type.payloadType().isRecord(), type.name());
        }
    }

    private static final Instant NOW = Instant.parse("2026-10-08T12:00:00Z");

    @Test
    void heartbeatRoundTripsOptionalMetricsWithoutLosingLegacyCapacity() {
        String legacy = Json.write(new Heartbeat("w", 1, 2, 3, NOW));
        assertFalse(Json.read(legacy, com.fasterxml.jackson.databind.JsonNode.class).has("metrics"));
        var message = (com.fasterxml.jackson.databind.node.ObjectNode) Json.read(legacy,
                com.fasterxml.jackson.databind.JsonNode.class);
        var metrics = message.putObject("metrics")
                .put("sequence", 3).put("sampleCount", 7).put("failureCount", 2).put("ewmaLatencyMillis", 25.25);
        Heartbeat parsed = Json.read(Json.write(message), Heartbeat.class);
        assertEquals(1, parsed.getActiveCount());
        assertEquals(2, parsed.getQueuedCount());
        assertEquals(3, parsed.getAvailableQueueSlots());
        assertEquals(metrics, Json.tree(parsed).path("metrics"));

        // The optional extension can be rejected separately from a valid base heartbeat.
        message.put("metrics", "malformed metrics");
        Heartbeat malformed = Json.read(Json.write(message), Heartbeat.class);
        assertEquals(1, malformed.getActiveCount());
        assertEquals("malformed metrics", Json.tree(malformed).path("metrics").textValue());
    }

    static Stream<ProtocolMessage> messages() {
        return Stream.of(
                new ProtocolMessage(3, MessageType.REGISTER, 1,
                        new Register("w1", "orders", "localhost", 0, Set.of("pay"),
                                Map.of("region", Set.of("east", "west")), 2, 8)),
                new ProtocolMessage(3, MessageType.REGISTER_ACK, 2,
                        new RegisterAck(true, null, "app1", "broker1")),
                new ProtocolMessage(3, MessageType.HEARTBEAT, 3,
                        new Heartbeat("w1", 2, 1, 7, NOW)),
                new ProtocolMessage(3, MessageType.HEARTBEAT_ACK, 4,
                        new HeartbeatAck(true, null)),
                new ProtocolMessage(3, MessageType.DISPATCH_TASK, 5,
                        new DispatchTask("j1", "t1", "550e8400-e29b-41d4-a716-446655440000", 1, "pay", Json.tree(Map.of("amount", 3)), 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30))),
                new ProtocolMessage(3, MessageType.DISPATCH_ACK, 6,
                        new DispatchAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", true, null)),
                new ProtocolMessage(3, MessageType.TASK_STARTED, 7,
                        new TaskStarted("j1", "t1", "550e8400-e29b-41d4-a716-446655440000", 1, "1", "w1", NOW)),
                new ProtocolMessage(3, MessageType.TASK_SUCCESS, 8,
                        new TaskSuccess("j1", "t1", "550e8400-e29b-41d4-a716-446655440000", 1, "1", "w1", NOW, Json.tree("done"))),
                new ProtocolMessage(3, MessageType.TASK_FAILED, 9,
                        new TaskFailed("j1", "t1", "550e8400-e29b-41d4-a716-446655440000", 1, "1", "w1", NOW, "failed", null, true)),
                new ProtocolMessage(3, MessageType.CANCEL_TASK, 10,
                        new CancelTask("j1", "t1", "550e8400-e29b-41d4-a716-446655440000", 1, "1", CancelReason.TIMEOUT)),
                new ProtocolMessage(3, MessageType.CANCEL_RESULT, 11,
                        new CancelResult("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", CancelStatus.ACCEPTED, null)),
                new ProtocolMessage(3, MessageType.TASK_STOPPED, 12,
                        new TaskStopped("j1", "t1", "550e8400-e29b-41d4-a716-446655440000", 1, "1", "w1", NOW, CancelReason.TIMEOUT)),
                new ProtocolMessage(3, MessageType.REPORT_ACK, 13,
                        new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null)),
                new ProtocolMessage(3, MessageType.LEASE_RENEW, 14,
                        new LeaseRenew("j", "t", "w", "550e8400-e29b-41d4-a716-446655440000", 1, "1", 1)),
                new ProtocolMessage(3, MessageType.LEASE_RENEW_ACK, 15,
                        new LeaseRenewAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", 1,
                                ReportDisposition.APPLIED, NOW, 1000L, null)));
    }

    @ParameterizedTest
    @MethodSource("messages")
    void everyDtoAndEnvelopeRoundTrips(ProtocolMessage message) {
        assertEquals(Json.tree(message.getPayload()), Json.tree(Json.read(Json.write(message.getPayload()),
                message.getType().payloadType())));
        assertEquals(Json.tree(message), Json.tree(ProtocolJson.read(ProtocolJson.write(message))));
        assertEquals(message.getType(), MessageType.fromCode(message.getType().code()));
    }

    @Test
    void fixturesCoverEveryMessageTypeAndUniqueCode() {
        assertEquals(EnumSet.allOf(MessageType.class),
                messages().map(ProtocolMessage::getType).collect(
                        java.util.stream.Collectors.toCollection(() -> EnumSet.noneOf(MessageType.class))));
        assertEquals(MessageType.values().length,
                Arrays.stream(MessageType.values()).map(MessageType::code).distinct().count());
    }

    @Test
    void rejectsInvalidHeadersAndMismatchedPayload() {
        var ack = new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null);
        assertThrows(IllegalArgumentException.class, () -> new ProtocolMessage(1, MessageType.REPORT_ACK, 1, ack));
        assertThrows(IllegalArgumentException.class, () -> new ProtocolMessage(3, MessageType.REPORT_ACK, 0, ack));
        assertThrows(IllegalArgumentException.class, () -> new ProtocolMessage(3, MessageType.REGISTER, 1, ack));
        assertThrows(IllegalArgumentException.class, () -> MessageType.fromCode(999));
        assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(
                "{\"version\":3,\"type\":\"FUTURE\",\"requestId\":1,\"payload\":{}}"));
        assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(
                "{\"version\":3,\"type\":\"REPORT_ACK\",\"requestId\":1,\"payload\":{\"accepted\":true}}"));
        assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(
                "{\"version\":3,\"type\":0,\"requestId\":1,\"payload\":{}}"));
        assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(
                "{\"type\":\"REPORT_ACK\",\"requestId\":1,\"payload\":{}}"));
    }

    @Test
    void optionalFieldsCanBeAbsentButRequiredFieldsCannot() {
        DispatchTask task = Json.read(
                "{\"jobId\":\"j\",\"taskId\":\"t\",\"executionId\":\"550e8400-e29b-41d4-a716-446655440000\",\"attemptNo\":1,\"fencingToken\":\"1\",\"leaseDurationMillis\":30000,\"leaseExpireAt\":\"2026-10-29T10:00:30Z\",\"executorName\":\"handler\",\"timeoutMillis\":1000}", DispatchTask.class);
        assertEquals("j", task.getJobId());
        assertEquals("t", task.getTaskId());
        assertEquals("handler", task.getExecutorName());
        assertEquals(1000, task.getTimeoutMillis());
        assertNull(task.getParameters());
        ReportAck ack = Json.read("{\"taskId\":\"t\",\"executionId\":\"550e8400-e29b-41d4-a716-446655440000\",\"attemptNo\":1,\"fencingToken\":\"1\",\"disposition\":\"REJECTED\",\"future\":true}", ReportAck.class);
        assertFalse(ack.isAccepted());
        assertNull(ack.getMessage());
        assertThrows(IllegalArgumentException.class, () -> Json.read("{}", TaskStarted.class));
        assertThrows(IllegalArgumentException.class, () -> Json.read(
                "{\"jobId\":\"j\",\"taskId\":\"t\",\"reason\":\"OTHER\"}", CancelTask.class));
        assertThrows(IllegalArgumentException.class, () -> Json.read(
                "{\"jobId\":\"j\",\"taskId\":\"t\",\"reason\":0}", CancelTask.class));
    }

    @Test
    void validatesRegistrationAndDefensivelyCopiesTags() {
        Set<String> values = new HashSet<>(Set.of("east"));
        Map<String, Set<String>> tags = new HashMap<>(Map.of("region", values));
        Register register = new Register("w", "app", "host", 0, Set.of("handler"), tags, 1, 0);
        values.add("west");
        tags.clear();
        assertEquals(Map.of("region", Set.of("east")), register.getTags());
        assertThrows(UnsupportedOperationException.class, () -> register.getTags().get("region").add("other"));
        assertThrows(IllegalArgumentException.class,
                () -> new Register("w", "app", "host", 65536, Set.of("h"), Map.of(), 1, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new Register("w", "app", "host", 1, Set.of(), Map.of(), 1, 0));
        assertThrows(IllegalArgumentException.class, () -> new Heartbeat("w", -1, 0, 0, NOW));
        assertThrows(IllegalArgumentException.class, () -> new DispatchTask("j", "t", "550e8400-e29b-41d4-a716-446655440000", 1, "h", null, 0, null, "1", 30000L, java.time.Instant.now().plusSeconds(30)));
    }

    @Test
    void measuresPayloadLimitInUtf8BytesIncludingJsonOverhead() {
        int overhead = Json.writeBytes(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.REJECTED, "")).length;
        String exact = "x".repeat(ProtocolMessage.MAX_PAYLOAD_BYTES - overhead);
        var allowed = new ProtocolMessage(3, MessageType.REPORT_ACK, 1, new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.REJECTED, exact));
        assertEquals(ProtocolMessage.MAX_PAYLOAD_BYTES, allowed.payloadSize());
        ProtocolMessage decoded = ProtocolJson.read(ProtocolJson.write(allowed));
        assertEquals(ProtocolMessage.MAX_PAYLOAD_BYTES, decoded.payloadSize());
        assertEquals(exact, ((ReportAck) decoded.getPayload()).getMessage());
        assertThrows(IllegalArgumentException.class,
                () -> new ProtocolMessage(3, MessageType.REPORT_ACK, 1, new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.REJECTED, exact + "x")));
        String multibyte = "中".repeat((ProtocolMessage.MAX_PAYLOAD_BYTES - overhead) / 3 + 1);
        assertTrue(multibyte.length() < exact.length());
        assertThrows(IllegalArgumentException.class,
                () -> new ProtocolMessage(3, MessageType.REPORT_ACK, 1, new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.REJECTED, multibyte)));
    }

    @Test
    void cancellationAcceptanceIsNotAStopReport() {
        assertNotEquals(MessageType.CANCEL_RESULT, MessageType.TASK_STOPPED);
        assertEquals(CancelStatus.ACCEPTED,
                Json.read("{\"taskId\":\"t\",\"executionId\":\"550e8400-e29b-41d4-a716-446655440000\",\"attemptNo\":1,\"fencingToken\":\"1\",\"status\":\"ACCEPTED\"}", CancelResult.class).getStatus());
        assertThrows(IllegalArgumentException.class, () -> Json.read(
                "{\"jobId\":\"j\",\"taskId\":\"t\",\"workerId\":\"w\",\"reportedAt\":null}",
                TaskStopped.class));
    }

    @Test
    void dispatchCapacityRejectionIsAdditiveAndCannotAccompanyAcceptance() {
        String executionId = "550e8400-e29b-41d4-a716-446655440000";
        DispatchAck legacy = new DispatchAck("task", executionId, 1, "2", false, "legacy refusal");
        assertNull(Json.read(Json.write(legacy), DispatchAck.class).getRejectionCode());
        assertFalse(Json.tree(legacy).has("rejectionCode"));

        DispatchAck reply = new DispatchAck("task", executionId, 1, "2", false, "queue is full",
                DispatchAck.RejectionCode.QUEUE_FULL_BEFORE_START);
        var wire = (com.fasterxml.jackson.databind.node.ObjectNode) Json.tree(reply);
        DispatchAck decoded = Json.read(Json.write(wire), DispatchAck.class);
        assertFalse(decoded.isAccepted());
        assertEquals(DispatchAck.RejectionCode.QUEUE_FULL_BEFORE_START, decoded.getRejectionCode());
        wire.put("accepted", true);
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(wire), DispatchAck.class));
        wire.put("accepted", false);
        wire.put("rejectionCode", "UNKNOWN_CODE");
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(wire), DispatchAck.class));
        wire.put("rejectionCode", 0);
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(wire), DispatchAck.class));
    }

    @Test
    void requiredPrimitivesCannotSilentlyDefault() {
        for (String json : List.of("{}", "{\"accepted\":null}")) {
            assertThrows(IllegalArgumentException.class, () -> Json.read(json, ReportAck.class));
            assertThrows(IllegalArgumentException.class, () -> Json.read(json, DispatchAck.class));
            assertThrows(IllegalArgumentException.class, () -> Json.read(json, HeartbeatAck.class));
            assertThrows(IllegalArgumentException.class, () -> Json.read(json, RegisterAck.class));
        }
        String heartbeat = Json.write(new Heartbeat("w", 0, 0, 1, NOW));
        for (String field : List.of("activeCount", "queuedCount", "availableQueueSlots")) {
            var missing = (com.fasterxml.jackson.databind.node.ObjectNode)
                    Json.read(heartbeat, com.fasterxml.jackson.databind.JsonNode.class);
            missing.remove(field);
            assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(missing), Heartbeat.class));
            missing.putNull(field);
            assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(missing), Heartbeat.class));
        }
        var failed = (com.fasterxml.jackson.databind.node.ObjectNode)
                Json.tree(new TaskFailed("j", "t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", "w", NOW, "failed", null, false));
        failed.remove("executionStopped");
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(failed), TaskFailed.class));
        failed.putNull("executionStopped");
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(failed), TaskFailed.class));
    }

    @Test
    void validatesRequestIdOnTheWireWithoutNumericTruncation() {
        for (String value : List.of("-1", "0", "9223372036854775808", "1.5", "null", "\"1\"")) {
            String message = "{\"version\":3,\"type\":\"REPORT_ACK\",\"requestId\":" + value
                    + ",\"payload\":{\"accepted\":true}}";
            assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(message));
        }
        assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(
                "{\"version\":3,\"type\":\"REPORT_ACK\",\"payload\":{\"accepted\":true}}"));
        var maximum = new ProtocolMessage(3, MessageType.REPORT_ACK, Long.MAX_VALUE, new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
        assertEquals(Long.MAX_VALUE, ProtocolJson.read(ProtocolJson.write(maximum)).getRequestId());
    }

    @Test
    void inboundUnknownFieldsStillCountTowardPayloadLimit() {
        String large = "x".repeat(ProtocolMessage.MAX_PAYLOAD_BYTES);
        String message = "{\"version\":3,\"type\":\"REPORT_ACK\",\"requestId\":1,\"payload\":"
                + "{\"accepted\":true,\"future\":\"" + large + "\"}}";
        assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(message));
        String known = message.replace("\"future\"", "\"message\"");
        assertThrows(IllegalArgumentException.class, () -> ProtocolJson.read(known));
    }

    @Test
    void jsonPayloadsCannotBeMutatedAfterValidation() {
        var input = (com.fasterxml.jackson.databind.node.ObjectNode) Json.tree(Map.of("key", "original"));
        var dispatch = new DispatchTask("j", "t", "550e8400-e29b-41d4-a716-446655440000", 1, "handler", input, 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30));
        var success = new TaskSuccess("j", "t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", "w", NOW, input);
        input.put("key", "changed");
        ((com.fasterxml.jackson.databind.node.ObjectNode) dispatch.getParameters()).put("key", "changed again");
        ((com.fasterxml.jackson.databind.node.ObjectNode) success.getResult()).put("key", "changed again");
        assertEquals("original", dispatch.getParameters().get("key").textValue());
        assertEquals("original", success.getResult().get("key").textValue());
    }
}
