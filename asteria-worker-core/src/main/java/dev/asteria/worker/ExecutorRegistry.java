package dev.asteria.worker;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Immutable registry retaining the supplied executors, including Spring proxies. */
public final class ExecutorRegistry {
    private final Map<String, TaskExecutor> executors;

    public ExecutorRegistry(Collection<? extends TaskExecutor> executors) {
        this(named(executors));
    }

    /** Accepts names resolved by the Spring starter without unwrapping executor proxies. */
    public ExecutorRegistry(Map<String, TaskExecutor> executors) {
        executors.forEach((name, executor) -> {
            checkName(name);
            Objects.requireNonNull(executor, "executor");
        });
        if (executors.isEmpty()) {
            throw new IllegalArgumentException("At least one executor is required");
        }
        this.executors = Map.copyOf(executors);
    }

    private static Map<String, TaskExecutor> named(Collection<? extends TaskExecutor> executors) {
        Map<String, TaskExecutor> result = new LinkedHashMap<>();
        for (TaskExecutor executor : executors) {
            String name = executor.name();
            checkName(name);
            if (result.putIfAbsent(name, executor) != null) {
                throw new IllegalArgumentException("Duplicate executor name: " + name);
            }
        }
        return result;
    }

    private static void checkName(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Executor name is required");
        }
    }

    public Set<String> names() {
        return executors.keySet();
    }

    public Optional<TaskExecutor> find(String name) {
        return Optional.ofNullable(executors.get(name));
    }
}
