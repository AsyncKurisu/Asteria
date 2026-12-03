package dev.asteria.worker;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TaskContextTest {
    @Test
    void acceptsOptionalRunIdWithoutChangingLegacyConstructor() {
        TaskContext context = new TaskContext("task", "job",
                "550e8400-e29b-41d4-a716-446655440000", 2, null, "run-42");
        assertEquals("run-42", context.getRunId());
        assertNull(new TaskContext("task", "job",
                "550e8400-e29b-41d4-a716-446655440000", 2, null).getRunId());
        assertNull(new TaskContext("task", "job",
                "550e8400-e29b-41d4-a716-446655440000", 2, null, null).getRunId());
        for (String blank : new String[]{"", " ", "\t\n"}) {
            assertThrows(IllegalArgumentException.class, () -> new TaskContext("task", "job",
                    "550e8400-e29b-41d4-a716-446655440000", 2, null, blank));
        }
    }

    @Test
    void preservesReadOnlyAttemptIdentityAndRejectsInvalidContext() {
        String executionId = "550e8400-e29b-41d4-a716-446655440000";
        TaskContext context = new TaskContext("task", "job", executionId, 2, null);
        assertEquals(executionId, context.getExecutionId());
        assertEquals(2, context.getAttemptNo());
        assertThrows(IllegalArgumentException.class, () -> new TaskContext("task", "job", "task", 2, null));
        assertThrows(IllegalArgumentException.class, () -> new TaskContext("task", "job", executionId, 0, null));
        assertThrows(IllegalArgumentException.class, () -> new TaskContext("task", "job", executionId.toUpperCase(), 2, null));
    }

    @Test
    void isolatesParametersAndResultsFromCallerMutation() {
        ObjectNode input = JsonNodeFactory.instance.objectNode().put("value", "original");
        TaskContext context = new TaskContext("task", "job", "550e8400-e29b-41d4-a716-446655440000", 1, input, "run-42");
        input.put("value", "mutated");
        assertEquals("original", context.getParameters().get("value").asText());
        ((ObjectNode) context.getParameters()).put("value", "getter mutation");
        assertEquals("original", context.getParameters().get("value").asText());
        context.setResult(input);
        input.put("value", "later mutation");
        assertEquals("mutated", context.getResult().get("value").asText());
        ((ObjectNode) context.getResult()).put("value", "getter mutation");
        assertEquals("mutated", context.getResult().get("value").asText());
        assertNull(new TaskContext("task", "job", "550e8400-e29b-41d4-a716-446655440000", 1, null).getParameters());
    }
}
