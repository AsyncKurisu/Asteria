package dev.asteria.storage;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;

class TaskLifecycleContractTest {
    @Test
    void lifecycleHasOneIdentityBearingMutationEntry() {
        assertDoesNotThrow(() -> {
            Class<?> event = Class.forName("dev.asteria.storage.TaskEvent");
            JdbcTaskStore.class.getMethod("applyTaskEvent", event);
            Class.forName("dev.asteria.storage.TaskStateMachine");
            Class.forName("dev.asteria.storage.AttemptStateMachine");
        });
        for (var method : JdbcTaskStore.class.getMethods()) {
            assertFalse(java.util.Set.of("assign", "acknowledge", "started", "finish", "reject",
                    "requestCancellation", "stopped", "uncertain", "disconnected", "releaseDueRetries",
                    "recoverUnconfirmedTasks", "markCancellationUnknown", "expireBeforeExecution")
                    .contains(method.getName()), method.getName());
        }
    }
}
