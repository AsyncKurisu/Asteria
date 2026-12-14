package dev.asteria.server;

import dev.asteria.common.json.Json;
import dev.asteria.broker.task.AdmissionMetrics;
import java.util.NoSuchElementException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TaskControllerTest {
    @Test
    void manualRetryRequiresVersionAndMeaningfulReasonWithoutInventingIdentity() {
        assertThrows(IllegalArgumentException.class, () -> new TaskController.ManualRetryRequest(null, "fix", null));
        assertThrows(IllegalArgumentException.class, () -> new TaskController.ManualRetryRequest(-1L, "fix", null));
        assertThrows(IllegalArgumentException.class, () -> new TaskController.ManualRetryRequest(1L, " ", null));
        assertThrows(IllegalArgumentException.class, () -> new TaskController.ManualRetryRequest(1L, "x".repeat(1025), null));
        assertThrows(IllegalArgumentException.class, () -> new TaskController.ManualRetryRequest(1L, "fix", " "));
        assertThrows(IllegalArgumentException.class, () -> new TaskController.ManualRetryRequest(1L, "fix", "x".repeat(129)));
        var request = new TaskController.ManualRetryRequest(0L, "x".repeat(1024), null);
        assertEquals(0L, request.getExpectedVersion());
        assertNull(request.getOperator());
    }

    @Test
    void optionalOperatorRoundTripsAsUnverifiedCallerMetadata() {
        var request = Json.read("{\"expectedVersion\":8,\"reason\":\"downstream fixed\",\"operator\":\"ops\"}",
                TaskController.ManualRetryRequest.class);
        var copied = Json.read(Json.write(request), TaskController.ManualRetryRequest.class);
        assertEquals(8, copied.getExpectedVersion());
        assertEquals("downstream fixed", copied.getReason());
        assertEquals("ops", copied.getOperator());
    }

    @Test
    void taskErrorsUseExistingManagementStatusContract() {
        TriggerErrors errors = new TriggerErrors(new AdmissionMetrics());
        assertEquals(400, errors.invalid(new IllegalArgumentException("bad cursor")).getStatusCode().value());
        assertEquals(404, errors.missing(new NoSuchElementException("Task missing")).getStatusCode().value());
        assertEquals(409, errors.conflict(new IllegalStateException("Task version changed")).getStatusCode().value());
        assertTrue(java.util.Arrays.asList(TriggerErrors.class.getAnnotation(
                org.springframework.web.bind.annotation.RestControllerAdvice.class).assignableTypes())
                .contains(TaskController.class));
    }

    @Test
    void databaseFailureIsServiceUnavailable() {
        TriggerErrors errors = new TriggerErrors(new AdmissionMetrics());
        assertEquals(503, errors.databaseUnavailable(
                new org.springframework.dao.DataAccessResourceFailureException("database unavailable"))
                .getStatusCode().value());
    }

    @Test
    void ownershipConflictIncludesDatabaseLeaseMetadata() {
        java.time.Instant expiry = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var response = new TriggerErrors(new AdmissionMetrics()).ownership(new dev.asteria.storage.BucketOwnershipException(
                7, "owner", "http://owner", "ACTIVE", 4L, expiry, true));
        assertEquals(409, response.getStatusCode().value());
        assertEquals(4L, response.getBody().get("epoch"));
        assertEquals(expiry, response.getBody().get("leaseExpireAt"));
        assertEquals("ACTIVE", response.getBody().get("state"));
        assertEquals(true, response.getBody().get("valid"));
    }

    @Test
    void delayedBacklog429IsCountedAsAnAdmissionRejection() {
        AdmissionMetrics metrics = new AdmissionMetrics();
        var response = new TriggerErrors(metrics).backlogFull(new dev.asteria.storage.DelayedBacklogFullException(7));
        assertEquals(429, response.getStatusCode().value());
        assertEquals(1L, metrics.snapshot().get("admission_rejected"));
        assertEquals(0L, metrics.snapshot().get("admission_delayed"));
    }
}
