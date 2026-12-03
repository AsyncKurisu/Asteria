package dev.asteria.broker.workflow;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/** Directed dependency between two Workflow nodes. */
public final class WorkflowEdgeConfiguration {
    private final String sourceNodeKey;
    private final String targetNodeKey;

    @JsonCreator
    public WorkflowEdgeConfiguration(@JsonProperty("sourceNodeKey") String sourceNodeKey,
                                     @JsonProperty("targetNodeKey") String targetNodeKey) {
        this.sourceNodeKey = sourceNodeKey;
        this.targetNodeKey = targetNodeKey;
    }

    public String getSourceNodeKey() {
        return sourceNodeKey;
    }

    public String getTargetNodeKey() {
        return targetNodeKey;
    }
}
