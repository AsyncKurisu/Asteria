package dev.asteria.broker.workflow;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import dev.asteria.broker.trigger.ExecutorConfiguration;

/** Immutable published configuration for one Workflow node. */
public final class WorkflowNodeConfiguration {
    private final String nodeKey;
    private final String type;
    private final String name;
    private final String description;
    private final ExecutorConfiguration executor;

    @JsonCreator
    public WorkflowNodeConfiguration(@JsonProperty("nodeKey") String nodeKey,
                                     @JsonProperty("type") String type,
                                     @JsonProperty("name") String name,
                                     @JsonProperty("description") String description,
                                     @JsonProperty("executor") ExecutorConfiguration executor) {
        this.nodeKey = nodeKey;
        this.type = type == null ? null : type.toUpperCase(java.util.Locale.ROOT);
        this.name = name;
        this.description = description;
        this.executor = executor;
    }

    public WorkflowNodeConfiguration(String nodeKey, String type, ExecutorConfiguration executor) {
        this(nodeKey, type, null, null, executor);
    }

    public String getNodeKey() {
        return nodeKey;
    }

    public String getType() {
        return type;
    }

    public String getName() {
        return name;
    }

    public String getDescription() {
        return description;
    }

    public ExecutorConfiguration getExecutor() {
        return executor;
    }
}
