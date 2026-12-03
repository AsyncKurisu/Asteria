package dev.asteria.protocol;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.*;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class LeaseRenewTest {
    private static final String EXECUTION = "550e8400-e29b-41d4-a716-446655440000";
    private static final Instant EXPIRY = Instant.parse("2026-10-29T10:00:30Z");

    @Test
    void requestAndEveryDispositionRoundTripInVersionTwo() {
        LeaseRenew request = request();
        assertEquals(Long.MAX_VALUE, request.getRenewSeq());
        assertEquals("worker", request.getWorkerId());
        assertEquals("job", request.getJobId());
        roundTrip(MessageType.LEASE_RENEW, request);
        for (ReportDisposition disposition : ReportDisposition.values()) {
            boolean accepted = disposition != ReportDisposition.REJECTED;
            LeaseRenewAck ack = new LeaseRenewAck("task", EXECUTION, 1, "9223372036854775807",
                    Long.MAX_VALUE, disposition, accepted ? EXPIRY : null, accepted ? 123L : null, "result");
            roundTrip(MessageType.LEASE_RENEW_ACK, ack);
            assertEquals(disposition, ack.getDisposition());
            assertEquals(accepted ? EXPIRY : null, ack.getLeaseExpireAt());
            assertEquals(accepted ? 123L : null, ack.getRemainingLeaseMillis());
        }
        assertEquals(14, MessageType.LEASE_RENEW.code());
        assertEquals(15, MessageType.LEASE_RENEW_ACK.code());
        assertEquals(3, ProtocolMessage.CURRENT_VERSION);
        assertThrows(IllegalArgumentException.class,
                () -> new ProtocolMessage(1, MessageType.LEASE_RENEW, 1, request));
    }

    @Test
    void rejectsMalformedIdentityTokensSequencesAndRequiredFields() {
        for (Class<? extends Payload> type : List.of(LeaseRenew.class, LeaseRenewAck.class)) {
            ObjectNode base = (ObjectNode) Json.tree(type == LeaseRenew.class ? request() : ack());
            for (String field : List.of("taskId", "executionId", "attemptNo", "fencingToken", "renewSeq")) {
                ObjectNode missing = base.deepCopy();
                missing.remove(field);
                reject(missing, type);
                missing.putNull(field);
                reject(missing, type);
            }
            for (String field : List.of("attemptNo", "renewSeq")) {
                for (String raw : List.of("0", "-1", "1.0", "1.5", "\"1\"", "true", "9223372036854775808")) {
                    ObjectNode invalid = base.deepCopy();
                    invalid.set(field, Json.read(raw, com.fasterxml.jackson.databind.JsonNode.class));
                    reject(invalid, type);
                }
            }
            for (String token : List.of("0", "-1", "01", "+1", " 1", "1 ", "", "9223372036854775808")) {
                reject(base.deepCopy().put("fencingToken", token), type);
            }
            reject(base.deepCopy().put("fencingToken", 1), type);
            reject(base.deepCopy().put("executionId", "invalid"), type);
            reject(base.deepCopy().put("taskId", " "), type);
        }
        for (String field : List.of("jobId", "workerId")) {
            reject(((ObjectNode) Json.tree(request())).put(field, " "), LeaseRenew.class);
        }
        assertThrows(IllegalArgumentException.class,
                () -> new LeaseRenew("job", "task", "worker", EXECUTION, 1, "1", 0));
        assertThrows(IllegalArgumentException.class,
                () -> new LeaseRenew("job", "task", "worker", EXECUTION, 1, "01", 1));
    }

    @Test
    void acceptedAckRequiresCompletePositiveLeaseAndRejectedAckForbidsLease() {
        for (ReportDisposition disposition : List.of(ReportDisposition.APPLIED, ReportDisposition.DUPLICATE)) {
            ObjectNode base = ((ObjectNode) Json.tree(ack())).put("disposition", disposition.name());
            for (String field : List.of("leaseExpireAt", "remainingLeaseMillis", "disposition")) {
                ObjectNode invalid = base.deepCopy();
                invalid.remove(field);
                reject(invalid, LeaseRenewAck.class);
                invalid.putNull(field);
                reject(invalid, LeaseRenewAck.class);
            }
            for (String raw : List.of("0", "-1", "1.5", "\"1\"", "true", "9223372036854775808")) {
                ObjectNode invalid = base.deepCopy();
                invalid.set("remainingLeaseMillis", Json.read(raw, com.fasterxml.jackson.databind.JsonNode.class));
                reject(invalid, LeaseRenewAck.class);
            }
        }
        ObjectNode rejected = ((ObjectNode) Json.tree(ack())).put("disposition", "REJECTED");
        reject(rejected, LeaseRenewAck.class);
        rejected.remove("leaseExpireAt");
        reject(rejected, LeaseRenewAck.class);
        rejected.remove("remainingLeaseMillis");
        rejected.put("leaseExpireAt", EXPIRY.toString());
        reject(rejected, LeaseRenewAck.class);
        assertThrows(IllegalArgumentException.class, () -> new LeaseRenewAck("task", EXECUTION, 1,
                "1", 1, ReportDisposition.APPLIED, EXPIRY, 0L, null));
    }

    private static LeaseRenew request() {
        return new LeaseRenew("job", "task", "worker", EXECUTION, 1, "9223372036854775807", Long.MAX_VALUE);
    }

    private static LeaseRenewAck ack() {
        return new LeaseRenewAck("task", EXECUTION, 1, "9223372036854775807", Long.MAX_VALUE,
                ReportDisposition.APPLIED, EXPIRY, 123L, null);
    }

    private static void reject(ObjectNode json, Class<? extends Payload> type) {
        assertThrows(IllegalArgumentException.class, () -> Json.read(Json.write(json), type), json.toString());
    }

    private static void roundTrip(MessageType type, Payload payload) {
        ProtocolMessage original = new ProtocolMessage(3, type, 123, payload);
        ProtocolMessage restored = ProtocolJson.read(ProtocolJson.write(original));
        assertEquals(Json.tree(payload), Json.tree(restored.getPayload()));
        assertEquals(type, MessageType.fromCode(type.code()));
        assertEquals(123, restored.getRequestId());
    }
}
