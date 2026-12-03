package dev.asteria.protocol;

import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.LeaseRenewAck;
import dev.asteria.protocol.payload.ReportAck;
import dev.asteria.protocol.payload.ReportDisposition;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BrokerFencedAckTest {
    private static final String EXECUTION = "550e8400-e29b-41d4-a716-446655440000";

    @Test
    void brokerFencingIsAnExplicitRejectionWithoutExecutionLease() {
        ReportAck report = new ReportAck("task", EXECUTION, 1, "17", ReportDisposition.REJECTED,
                "Bucket authorization is no longer valid", "BROKER_FENCED");
        ReportAck copy = Json.read(Json.write(report), ReportAck.class);
        assertEquals("BROKER_FENCED", copy.getRejectionCode());
        assertFalse(copy.isAccepted());
        assertEquals("17", copy.getFencingToken());
        LeaseRenewAck renewal = new LeaseRenewAck("task", EXECUTION, 1, "17", 2,
                ReportDisposition.REJECTED, null, null, "Broker fenced", "BROKER_FENCED");
        LeaseRenewAck roundtrip = Json.read(Json.write(renewal), LeaseRenewAck.class);
        assertEquals("BROKER_FENCED", roundtrip.getRejectionCode());
        assertNull(roundtrip.getLeaseExpireAt());
        assertNull(roundtrip.getRemainingLeaseMillis());
        assertEquals(3, ProtocolMessage.CURRENT_VERSION);
    }

    @Test
    void brokerFencingCannotBeReportedAsAnAcceptedOutcome() {
        for (ReportDisposition disposition : new ReportDisposition[]{
                ReportDisposition.APPLIED, ReportDisposition.DUPLICATE}) {
            assertThrows(IllegalArgumentException.class, () -> new ReportAck("task", EXECUTION, 1,
                    "17", disposition, null, "BROKER_FENCED"));
        }
    }
}
