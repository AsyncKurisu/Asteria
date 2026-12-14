package dev.asteria.broker.task;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Releases due capacity delays within the task service's lifetime. */
final class DelayScanner implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(DelayScanner.class.getName());

    private final JdbcTaskStore store;
    private final BucketActivity activity;
    private final DelaySettings settings;
    private final BooleanSupplier permitted;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            new NamedThreads("task-delay-scan"));
    private volatile boolean closed;
    private TaskData cursor;
    private Instant dueThrough;

    DelayScanner(JdbcTaskStore store, BucketActivity activity, DelaySettings settings, BooleanSupplier permitted) {
        this.store = store;
        this.activity = activity;
        this.settings = settings;
        this.permitted = permitted;
    }

    void start() {
        executor.scheduleWithFixedDelay(this::scanSafely, 0, settings.scanIntervalMillis(), TimeUnit.MILLISECONDS);
    }

    private void scanSafely() {
        if (closed || !permitted.getAsBoolean()) {
            return;
        }
        try {
            scan();
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.ERROR, "Delay scan failed", failure);
        }
    }

    private void scan() {
        if (cursor == null) {
            dueThrough = store.databaseObservationTime();
        }
        var candidates = store.dueDelayedTaskCandidates(dueThrough, cursor == null ? null : cursor.getNextDispatchAt(),
                cursor == null ? null : cursor.getId(), settings.batchSize());
        for (var candidate : candidates) {
            if (closed || !permitted.getAsBoolean()) {
                return;
            }
            cursor = candidate.getTask();
            var scope = candidate.getScope();
            if (!store.isScopeCurrent(scope)) {
                continue;
            }
            try (var ignored = activity.begin(scope.getBucketId())) {
                store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DELAY_DUE, cursor, null, dueThrough, null)
                        .withScope(scope));
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.ERROR, "Could not release delayed Task " + cursor.getId(), failure);
            }
        }
        if (candidates.size() < settings.batchSize()) {
            cursor = null;
        }
    }

    @Override
    public void close() {
        closed = true;
        executor.shutdownNow();
        ExecutorShutdown.awaitTermination(executor, Duration.ofSeconds(15));
    }
}
