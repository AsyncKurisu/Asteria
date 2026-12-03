package dev.asteria.broker.workflow;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorkflowConfigurationTest {
    @Test
    void acceptsLinearBranchDiamondAndMultipleSinks() {
        assertDoesNotThrow(() -> configuration(
                List.of(start("start"), executor("a"), executor("b"), executor("c"), end("end")),
                List.of(edge("start", "a"), edge("a", "b"), edge("a", "c"),
                        edge("b", "end"), edge("c", "end"))).validate());

        assertDoesNotThrow(() -> configuration(
                List.of(start("start-a"), start("start-b"), executor("work-a"), end("end-a"), end("end-b")),
                List.of(edge("start-a", "work-a"), edge("work-a", "end-a"), edge("start-b", "end-b")))
                .validate());
    }

    @Test
    void rejectsDuplicateNodeKeysAndEdges() {
        assertThrows(IllegalArgumentException.class, () -> configuration(
                List.of(start("same"), end("same")), List.of()).validate());
        assertThrows(IllegalArgumentException.class, () -> configuration(
                List.of(start("start"), end("end")),
                List.of(edge("start", "end"), edge("start", "end"))).validate());
    }

    @Test
    void rejectsCyclesInvalidEdgesAndInvalidStartEndStructure() {
        assertThrows(IllegalArgumentException.class, () -> configuration(
                List.of(start("start"), executor("a"), executor("b"), end("end")),
                List.of(edge("start", "a"), edge("a", "b"), edge("b", "a"), edge("b", "end")))
                .validate());
        assertThrows(IllegalArgumentException.class, () -> configuration(
                List.of(start("start"), end("end")), List.of(edge("start", "missing"))).validate());
        assertThrows(IllegalArgumentException.class, () -> configuration(
                List.of(executor("root"), end("end")), List.of(edge("root", "end"))).validate());
        assertThrows(IllegalArgumentException.class, () -> configuration(
                List.of(start("start"), executor("orphan"), end("end")), List.of(edge("start", "end")))
                .validate());
    }

    @Test
    void executorNodesRequireSingleManualExecutorConfiguration() {
        ExecutorConfiguration broadcast = new ExecutorConfiguration("app", "executor", null, null,
                null, null, 0L, "BROADCAST");
        assertThrows(IllegalArgumentException.class, () -> configuration(
                List.of(start("start"), executor("work", broadcast), end("end")),
                List.of(edge("start", "work"), edge("work", "end"))).validate());
    }

    private WorkflowConfiguration configuration(List<WorkflowNodeConfiguration> nodes,
                                                List<WorkflowEdgeConfiguration> edges) {
        return new WorkflowConfiguration(nodes, edges);
    }

    private WorkflowNodeConfiguration start(String key) {
        return new WorkflowNodeConfiguration(key, "START", null);
    }

    private WorkflowNodeConfiguration end(String key) {
        return new WorkflowNodeConfiguration(key, "END", null);
    }

    private WorkflowNodeConfiguration executor(String key) {
        return executor(key, new ExecutorConfiguration("app", "executor", null));
    }

    private WorkflowNodeConfiguration executor(String key, ExecutorConfiguration configuration) {
        return new WorkflowNodeConfiguration(key, "EXECUTOR", configuration);
    }

    private WorkflowEdgeConfiguration edge(String source, String target) {
        return new WorkflowEdgeConfiguration(source, target);
    }
}
