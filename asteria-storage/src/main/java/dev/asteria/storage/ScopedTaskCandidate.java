package dev.asteria.storage;

import java.util.Objects;

/** Task and Bucket grant observed together by a maintenance scan. */
public final class ScopedTaskCandidate {
    private final TaskData task;
    private final BucketWriteScope scope;

    public ScopedTaskCandidate(TaskData task, BucketWriteScope scope) {
        this.task = Objects.requireNonNull(task);
        this.scope = Objects.requireNonNull(scope);
    }

    public TaskData getTask() {
        return task;
    }

    public BucketWriteScope getScope() {
        return scope;
    }
}
