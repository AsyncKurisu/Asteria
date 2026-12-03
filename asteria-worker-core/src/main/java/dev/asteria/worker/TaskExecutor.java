package dev.asteria.worker;

/** Business executor registered by name and invoked after Broker start confirmation. */
public interface TaskExecutor {
    void execute(TaskContext context) throws Exception;

    default String name() {
        return getClass().getName();
    }
}
