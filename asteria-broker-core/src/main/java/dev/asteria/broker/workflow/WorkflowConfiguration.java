package dev.asteria.broker.workflow;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.ProtocolMessage;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Published Workflow DAG. Drafts may be incomplete until publication validation. */
public final class WorkflowConfiguration {
    private static final int MAX_NODES = 100;
    private static final Set<String> NODE_TYPES = Set.of("START", "EXECUTOR", "END");

    private final List<WorkflowNodeConfiguration> nodes;
    private final List<WorkflowEdgeConfiguration> edges;

    @JsonCreator
    public WorkflowConfiguration(@JsonProperty("nodes") List<WorkflowNodeConfiguration> nodes,
                                 @JsonProperty("edges") List<WorkflowEdgeConfiguration> edges) {
        this.nodes = nodes == null ? List.of() : List.copyOf(nodes);
        this.edges = edges == null ? List.of() : List.copyOf(edges);
    }

    public List<WorkflowNodeConfiguration> getNodes() {
        return nodes;
    }

    public List<WorkflowEdgeConfiguration> getEdges() {
        return edges;
    }

    /** Validates the complete graph before it can become an immutable revision. */
    public void validate() {
        if (nodes.isEmpty() || nodes.size() > MAX_NODES) {
            throw new IllegalArgumentException("Workflow must contain 1..100 nodes");
        }
        Map<String, WorkflowNodeConfiguration> byKey = new LinkedHashMap<>();
        for (WorkflowNodeConfiguration node : nodes) {
            if (node == null || node.getNodeKey() == null || node.getNodeKey().isBlank()
                    || node.getNodeKey().length() > 128) {
                throw new IllegalArgumentException("Workflow node key must contain 1..128 characters");
            }
            if (byKey.putIfAbsent(node.getNodeKey(), node) != null) {
                throw new IllegalArgumentException("Duplicate Workflow node key: " + node.getNodeKey());
            }
            validateNode(node);
        }

        Map<String, Set<String>> successors = new HashMap<>();
        Map<String, Set<String>> predecessors = new HashMap<>();
        for (WorkflowNodeConfiguration node : nodes) {
            successors.put(node.getNodeKey(), new HashSet<>());
            predecessors.put(node.getNodeKey(), new HashSet<>());
        }
        for (WorkflowEdgeConfiguration edge : edges) {
            if (edge == null || edge.getSourceNodeKey() == null || edge.getTargetNodeKey() == null
                    || edge.getSourceNodeKey().isBlank() || edge.getTargetNodeKey().isBlank()) {
                throw new IllegalArgumentException("Workflow edges require source and target node keys");
            }
            WorkflowNodeConfiguration source = byKey.get(edge.getSourceNodeKey());
            WorkflowNodeConfiguration target = byKey.get(edge.getTargetNodeKey());
            if (source == null || target == null) {
                throw new IllegalArgumentException("Workflow edge references a missing node");
            }
            if (source.getNodeKey().equals(target.getNodeKey())) {
                throw new IllegalArgumentException("Workflow self edges are not allowed");
            }
            if (!successors.get(source.getNodeKey()).add(target.getNodeKey())) {
                throw new IllegalArgumentException("Duplicate Workflow edge: " + source.getNodeKey()
                        + " -> " + target.getNodeKey());
            }
            predecessors.get(target.getNodeKey()).add(source.getNodeKey());
        }

        List<String> starts = new ArrayList<>();
        List<String> ends = new ArrayList<>();
        for (WorkflowNodeConfiguration node : nodes) {
            String key = node.getNodeKey();
            if ("START".equals(node.getType())) {
                starts.add(key);
                if (!predecessors.get(key).isEmpty()) {
                    throw new IllegalArgumentException("START nodes cannot have predecessors");
                }
            }
            if ("END".equals(node.getType())) {
                ends.add(key);
                if (!successors.get(key).isEmpty()) {
                    throw new IllegalArgumentException("END nodes cannot have successors");
                }
            }
            if ("EXECUTOR".equals(node.getType())
                    && (predecessors.get(key).isEmpty() || successors.get(key).isEmpty())) {
                throw new IllegalArgumentException("EXECUTOR nodes must be between START and END nodes");
            }
        }
        if (starts.isEmpty() || ends.isEmpty()) {
            throw new IllegalArgumentException("Workflow requires at least one START and one END node");
        }
        if (hasCycle(predecessors, successors)) {
            throw new IllegalArgumentException("Workflow graph must be acyclic");
        }
        Set<String> fromStart = reachable(starts, successors);
        Set<String> toEnd = reachable(ends, predecessors);
        if (fromStart.size() != nodes.size() || toEnd.size() != nodes.size()) {
            throw new IllegalArgumentException("Every Workflow node must be on a START-to-END path");
        }
        if (Json.writeBytes(this).length > ProtocolMessage.MAX_PAYLOAD_BYTES - 2048) {
            throw new IllegalArgumentException("Workflow configuration exceeds the protocol payload limit");
        }
    }

    private void validateNode(WorkflowNodeConfiguration node) {
        if (node.getType() == null || !NODE_TYPES.contains(node.getType().toUpperCase(Locale.ROOT))) {
            throw new IllegalArgumentException("Unsupported Workflow node type: " + node.getType());
        }
        if (!"EXECUTOR".equals(node.getType())) {
            if (node.getExecutor() != null) {
                throw new IllegalArgumentException("Only EXECUTOR nodes may contain Executor configuration");
            }
            return;
        }
        ExecutorConfiguration executor = node.getExecutor();
        if (executor == null) {
            throw new IllegalArgumentException("EXECUTOR node requires Executor configuration");
        }
        executor.validate();
        if (!"SINGLE".equals(executor.getExecutionMode())) {
            throw new IllegalArgumentException("Workflow nodes only support SINGLE execution mode");
        }
        if (!"MANUAL".equals(executor.getSchedule().getType())) {
            throw new IllegalArgumentException("Workflow node schedules are not supported");
        }
    }

    private boolean hasCycle(Map<String, Set<String>> predecessors, Map<String, Set<String>> successors) {
        Map<String, Integer> indegrees = new HashMap<>();
        ArrayDeque<String> ready = new ArrayDeque<>();
        predecessors.forEach((key, values) -> {
            indegrees.put(key, values.size());
            if (values.isEmpty()) {
                ready.add(key);
            }
        });
        int visited = 0;
        while (!ready.isEmpty()) {
            String current = ready.removeFirst();
            visited++;
            for (String child : successors.get(current)) {
                int next = indegrees.compute(child, (key, value) -> value - 1);
                if (next == 0) {
                    ready.addLast(child);
                }
            }
        }
        return visited != predecessors.size();
    }

    private Set<String> reachable(List<String> roots, Map<String, Set<String>> graph) {
        Set<String> visited = new HashSet<>();
        ArrayDeque<String> pending = new ArrayDeque<>(roots);
        while (!pending.isEmpty()) {
            String current = pending.removeFirst();
            if (visited.add(current)) {
                pending.addAll(graph.get(current));
            }
        }
        return visited;
    }
}
