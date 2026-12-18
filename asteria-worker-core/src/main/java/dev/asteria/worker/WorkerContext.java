package dev.asteria.worker;

import dev.asteria.common.metrics.Telemetry;
import dev.asteria.common.thread.NamedThreads;

import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/** Owns the one bounded execution pool shared by all connections of a Worker. */
public final class WorkerContext implements AutoCloseable {
    final Telemetry telemetry;
    private final ExecutorRegistry executors;
    private final ThreadPoolExecutor pool;
    private final int queueCapacity;
    private final LongAdder capacityRejections = new LongAdder();

    public WorkerContext(ExecutorRegistry executors, int maxConcurrency, int queueCapacity) {
        this(executors, maxConcurrency, queueCapacity, Telemetry.OFF);
    }

    public WorkerContext(ExecutorRegistry executors, int maxConcurrency, int queueCapacity, Telemetry telemetry) {
        this.telemetry = Objects.requireNonNull(telemetry);
        this.executors = Objects.requireNonNull(executors);
        if (maxConcurrency <= 0 || queueCapacity < 0) {
            throw new IllegalArgumentException("Concurrency must be positive and queue capacity nonnegative");
        }
        this.queueCapacity = queueCapacity == 0 ? maxConcurrency : queueCapacity;
        pool = new ThreadPoolExecutor(maxConcurrency, maxConcurrency, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(this.queueCapacity), new NamedThreads("worker-execute"),
                (work, executor) -> {
                    if (executor.isShutdown()) {
                        throw new RejectedExecutionException("Worker execution pool is closed");
                    }
                    capacityRejections.increment();
                    throw new QueueFullException();
                });
        telemetry.gauge("worker.running.tasks", pool::getActiveCount);
        telemetry.gauge("worker.queue.length", () -> pool.getQueue().size());
        telemetry.gauge("worker.queue.capacity", this::getQueueCapacity);
        telemetry.counter("worker.reject.count", capacityRejections);
    }

    public ExecutorRegistry getExecutors() {
        return executors;
    }

    public int getMaxConcurrency() {
        return pool.getMaximumPoolSize();
    }

    public int getQueueCapacity() {
        return queueCapacity;
    }

    /** A best-effort capacity snapshot, never an execution reservation. */
    public Capacity capacity() {
        int queued = pool.getQueue().size();
        return new Capacity(pool.getActiveCount(), queued, queueCapacity - queued);
    }

    /** Submits work to the shared bounded execution pool, rejecting when full or closed. */
    public void execute(Runnable work) {
        pool.execute(work);
    }

    long capacityRejectionCount() {
        return capacityRejections.sum();
    }

    /** Removes a task only while it remains queued; a false result means it may already be running. */
    public boolean removeQueued(Runnable work) {
        return pool.remove(work);
    }

    @Override
    public void close() {
        pool.shutdownNow();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                System.getLogger(WorkerContext.class.getName()).log(System.Logger.Level.WARNING,
                        "Worker execution threads have not terminated");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    static final class QueueFullException extends RejectedExecutionException {
        private QueueFullException() {
            super("Worker execution queue is full");
        }
    }

    public static final class Capacity {
        private final int activeCount;
        private final int queuedCount;
        private final int availableQueueSlots;

        public Capacity(
                int activeCount,
                int queuedCount,
                int availableQueueSlots) {
            this.activeCount = activeCount;
            this.queuedCount = queuedCount;
            this.availableQueueSlots = availableQueueSlots;
        }

        public int getActiveCount() {
            return activeCount;
        }

        public int getQueuedCount() {
            return queuedCount;
        }

        public int getAvailableQueueSlots() {
            return availableQueueSlots;
        }
    }
}
