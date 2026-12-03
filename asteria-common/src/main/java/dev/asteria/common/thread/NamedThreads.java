package dev.asteria.common.thread;

import java.util.Objects;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;

/** Names component-owned threads without starting them or hiding their lifecycle. */
public final class NamedThreads implements ThreadFactory {
    private static final AtomicLong FACTORIES = new AtomicLong();
    private final AtomicLong sequence = new AtomicLong();
    private final String prefix;

    public NamedThreads(String component) {
        if (component == null || component.isBlank()) {
            throw new IllegalArgumentException("component must not be blank");
        }
        prefix = component + "-" + FACTORIES.incrementAndGet() + "-";
    }

    @Override
    public Thread newThread(Runnable task) {
        Thread thread = new Thread(Objects.requireNonNull(task), prefix + sequence.incrementAndGet());
        thread.setDaemon(false);
        thread.setPriority(Thread.NORM_PRIORITY);
        return thread;
    }
}
