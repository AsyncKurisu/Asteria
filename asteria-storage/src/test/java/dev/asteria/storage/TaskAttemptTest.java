package dev.asteria.storage;

import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class TaskAttemptTest {
    private final Instant now = Instant.parse("2026-10-21T00:00:00Z");

    @Test
    void unknownIsNotTerminalAndOnlyConfirmedOutcomesAreTerminal() {
        assertFalse(AttemptStatus.UNKNOWN.isTerminal());
        assertFalse(AttemptStatus.CANCEL_REQUESTED.isTerminal());
        assertTrue(AttemptStatus.SUCCESS.isTerminal());
        assertTrue(AttemptStatus.FAILED.isTerminal());
        assertTrue(AttemptStatus.TIMED_OUT.isTerminal());
    }

    @Test
    void attemptRequiresPositiveNumberBoundWorkerAndConsistentFinishEvidence() {
        assertThrows(IllegalArgumentException.class, () -> attempt(0, "worker", AttemptStatus.DISPATCHING, null));
        assertThrows(IllegalArgumentException.class, () -> attempt(1, " ", AttemptStatus.DISPATCHING, null));
        assertThrows(IllegalArgumentException.class, () -> attempt(1, "worker", AttemptStatus.UNKNOWN, now));
        assertThrows(IllegalArgumentException.class, () -> attempt(1, "worker", AttemptStatus.SUCCESS, null));
        assertEquals(now, attempt(1, "worker", AttemptStatus.SUCCESS, now).getFinishedTime());
    }

    @Test
    void taskQuerySerializesStableIdentityAndSequenceAsAdditiveFields() {
        String executionId = UUID.randomUUID().toString();
        TaskData task = new TaskData(UUID.randomUUID().toString(), "job", executionId, 2,
                "worker", null, "RUNNING", null, null, null, now, now,
                null, 1, null, null, now, 4);
        var json = Json.read(Json.write(task), com.fasterxml.jackson.databind.JsonNode.class);
        assertEquals(executionId, json.get("executionId").asText());
        assertEquals(2, json.get("currentAttemptNo").asInt());
        assertEquals(1, json.get("retryCount").asInt());
        assertEquals(4, json.get("version").asLong());
        assertNotNull(json.get("updatedTime"));
    }

    private TaskAttempt attempt(int number, String worker, AttemptStatus status, Instant finished) {
        return new TaskAttempt(UUID.randomUUID().toString(), "task", number, worker, status,
                now, null, finished, null, null, null, null, null, now, now);
    }
}
