package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Worker registration; port is metadata and may be zero for an outbound-only Worker. */
public final class Register implements Payload {

    private final String workerId;

    private final String appName;

    private final String host;

    private final int port;

    private final Set<String> executorNames;

    private final Map<String, Set<String>> tags;

    private final int maxConcurrency;

    private final int queueCapacity;

    @JsonCreator
    public Register(
            @JsonProperty(value = "workerId") String workerId,
            @JsonProperty(value = "appName") String appName,
            @JsonProperty(value = "host") String host,
            @JsonProperty(value = "port", required = true) int port,
            @JsonProperty(value = "executorNames") Set<String> executorNames,
            @JsonProperty(value = "tags") Map<String, Set<String>> tags,
            @JsonProperty(value = "maxConcurrency", required = true) int maxConcurrency,
            @JsonProperty(value = "queueCapacity", required = true) int queueCapacity) {
        Fields.text(workerId, "workerId");
        Fields.text(appName, "appName");
        Fields.text(host, "host");
        if (port < 0 || port > 65535 || maxConcurrency <= 0) {
            throw new IllegalArgumentException("Invalid port or maxConcurrency");
        }
        Fields.nonnegative(queueCapacity, "queueCapacity");
        executorNames = Set.copyOf(Objects.requireNonNull(executorNames, "executorNames"));
        if (executorNames.isEmpty()) {
            throw new IllegalArgumentException("executorNames must not be empty");
        }
        executorNames.forEach(name -> Fields.text(name, "executorName"));
        Map<String, Set<String>> copied = new HashMap<>();
        if (tags != null) {
            tags.forEach((key, values) -> {
                Fields.text(key, "tag key");
                Set<String> immutableValues = Set.copyOf(values);
                immutableValues.forEach(value -> Fields.text(value, "tag value"));
                copied.put(key, immutableValues);
            });
        }
        tags = Map.copyOf(copied);
        this.workerId = workerId;
        this.appName = appName;
        this.host = host;
        this.port = port;
        this.executorNames = executorNames;
        this.tags = tags;
        this.maxConcurrency = maxConcurrency;
        this.queueCapacity = queueCapacity;
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getAppName() {
        return appName;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public Set<String> getExecutorNames() {
        return executorNames;
    }

    public Map<String, Set<String>> getTags() {
        return tags;
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public int getQueueCapacity() {
        return queueCapacity;
    }
}
