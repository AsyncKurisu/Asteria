package dev.asteria.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.DispatchTask;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DispatchTaskContextTest {
    private static final String EXECUTION_ID = "550e8400-e29b-41d4-a716-446655440000";

    @Test
    void dispatchRoundTripPreservesOptionalRunAssociation() {
        ObjectNode payload = payload().put("runId", "run-42");
        DispatchTask task = Json.read(Json.write(payload), DispatchTask.class);
        assertEquals("run-42", task.getRunId());
        assertEquals("run-42", Json.tree(task).path("runId").asText());
        assertEquals(EXECUTION_ID, task.getExecutionId());
        assertEquals(2, task.getAttemptNo());
        assertEquals("value", task.getParameters().path("input").asText());
    }

    @Test
    void missingAndNullRunIdRemainCompatibleButBlankIsRejected() {
        assertFalse(Json.tree(Json.read(Json.write(payload()), DispatchTask.class)).has("runId"));
        assertFalse(Json.tree(Json.read(Json.write(payload().putNull("runId")), DispatchTask.class)).has("runId"));
        for (String blank : new String[]{"", " ", "\t\n"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> Json.read(Json.write(payload().put("runId", blank)), DispatchTask.class));
        }
    }

    @Test
    void constructorKeepsJsonIsolationAndOmitsAbsentRunId() {
        ObjectNode parameters = (ObjectNode) payload().get("parameters");
        DispatchTask task = new DispatchTask("job", "task", EXECUTION_ID, 2, "echo", parameters, 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30));
        parameters.put("input", "changed");
        assertEquals("value", task.getParameters().path("input").asText());
        ((ObjectNode) task.getParameters()).put("input", "getter mutation");
        assertEquals("value", task.getParameters().path("input").asText());
        assertFalse(Json.tree(task).has("runId"));
        assertNull(task.getRunId());
    }

    @Test
    void fullConstructorPreservesValidationAndJsonIsolation() {
        ObjectNode parameters = (ObjectNode) payload().get("parameters");
        DispatchTask task = new DispatchTask("job", "task", EXECUTION_ID, 2, "echo", parameters, 1000, "run-42", "1", 30000L, java.time.Instant.now().plusSeconds(30));
        parameters.put("input", "changed");
        ((ObjectNode) task.getParameters()).put("input", "getter mutation");
        assertEquals("value", task.getParameters().path("input").asText());
        assertEquals("run-42", task.getRunId());
        for (String blank : new String[]{"", " ", "\t\n"}) {
            assertThrows(IllegalArgumentException.class, () -> new DispatchTask("job", "task",
                    EXECUTION_ID, 2, "echo", null, 1000, blank, "1", 30000L, java.time.Instant.now().plusSeconds(30)));
        }
        assertNull(new DispatchTask("job", "task", EXECUTION_ID, 2, "echo", null, 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30)).getRunId());
        assertThrows(IllegalArgumentException.class, () -> new DispatchTask("job", "task",
                EXECUTION_ID.toUpperCase(), 2, "echo", null, 1000, "run-42", "1", 30000L, java.time.Instant.now().plusSeconds(30)));
        assertThrows(IllegalArgumentException.class, () -> new DispatchTask("job", "task",
                EXECUTION_ID, 0, "echo", null, 1000, "run-42", "1", 30000L, java.time.Instant.now().plusSeconds(30)));
    }

    @Test
    void versionThreeIgnoresUnknownPayloadFields() {
        ObjectNode source = payload().put("runId", "run-42").put("futureField", "ignored");
        DispatchTask task = Json.read(Json.write(source), DispatchTask.class);
        assertEquals("run-42", task.getRunId());
        assertEquals("1", task.getFencingToken());
        assertEquals("value", task.getParameters().path("input").asText());
        assertFalse(Json.tree(task).has("futureField"));
    }

    private static ObjectNode payload() {
        return (ObjectNode) Json.tree(new DispatchTask("job", "task", EXECUTION_ID, 2, "echo",
                Json.read("{\"input\":\"value\"}", JsonNode.class), 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30)));
    }

}
