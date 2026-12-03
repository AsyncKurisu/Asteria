package dev.asteria.broker.trigger;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonValue;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.asteria.storage.retry.RetryPolicy;

/** Validated retry policy stored with a published Trigger revision. */
public final class RetryConfiguration {
    private final RetryPolicy policy;

    public RetryConfiguration() {
        this(0, 0);
    }

    public RetryConfiguration(int maxRetry, long retryIntervalMillis) {
        this.policy = RetryPolicy.fixed(maxRetry, retryIntervalMillis);
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public RetryConfiguration(JsonNode node) {
        this.policy = RetryPolicy.fromJson(node);
    }

    public void validate() {
        // Construction validates every policy field.
    }

    public int getMaxRetry() {
        return policy.getMaxRetry();
    }

    public Long getRetryIntervalMillis() {
        return policy.getRetryIntervalMillis();
    }

    @JsonIgnore
    public RetryPolicy toPolicy() {
        return policy;
    }

    @JsonValue
    public JsonNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("type", policy.getType());
        node.put("maxRetry", policy.getMaxRetry());
        if ("FIXED".equals(policy.getType())) {
            node.put("retryIntervalMillis", policy.getRetryIntervalMillis());
        } else {
            node.put("baseDelayMillis", policy.getBaseDelayMillis());
            node.put("maxDelayMillis", policy.getMaxDelayMillis());
            node.put("multiplier", policy.getMultiplier());
            node.put("jitterRatio", policy.getJitterRatio());
        }
        return node;
    }
}
