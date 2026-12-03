package dev.asteria.storage;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Registration data persisted independently of transport DTOs. */
public final class WorkerRegistration {
    private final String workerId;
    private final String applicationName;
    private final String host;
    private final int port;
    private final Set<String> executorNames;
    private final Map<String, Set<String>> tags;
    private final int maxConcurrency;
    private final int queueCapacity;

    public WorkerRegistration(
            String workerId,
            String applicationName,
            String host,
            int port,
            Set<String> executorNames,
            Map<String, Set<String>> tags,
            int maxConcurrency,
            int queueCapacity) {
        if (workerId == null || workerId.isBlank() || workerId.length() > 128
                || applicationName == null || applicationName.isBlank() || applicationName.length() > 255
                || host == null || host.isBlank() || host.length() > 255
                || port < 0 || port > 65535 || maxConcurrency < 1 || queueCapacity < 0) {
            throw new IllegalArgumentException("Invalid Worker registration");
        }
        executorNames = Set.copyOf(executorNames);
        if (executorNames.isEmpty() || executorNames.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Executor names are required");
        }
        Map<String, Set<String>> copy = new HashMap<>();
        tags.forEach((key, values) -> copy.put(key, Set.copyOf(values)));
        tags = Map.copyOf(copy);
        this.workerId = workerId;
        this.applicationName = applicationName;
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

    public String getApplicationName() {
        return applicationName;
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
