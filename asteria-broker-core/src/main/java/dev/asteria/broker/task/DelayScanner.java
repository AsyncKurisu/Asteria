package dev.asteria.broker.task;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.storage.BucketWriteScope;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;

/** Releases due capacity delays within the task service's lifetime. */
final class DelayScanner implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(DelayScanner.class.getName());

    private final JdbcTaskStore store;
    private final BucketActivity activity;
    private final DelaySettings settings;
    private final BooleanSupplier permitted;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            new NamedThreads("task-delay-scan"));
    private final IntSupplier releaseLimit;
    private final BiConsumer<TaskData, BucketWriteScope> dispatch;
    private long lastProbe = System.nanoTime();
    private volatile boolean closed;
    private TaskData cursor;
    private Instant dueThrough;

    DelayScanner(JdbcTaskStore store, BucketActivity activity, DelaySettings settings, BooleanSupplier permitted,
                 IntSupplier releaseLimit, BiConsumer<TaskData, BucketWriteScope> dispatch) {
        this.releaseLimit = releaseLimit;
        this.dispatch = dispatch;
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
        int budget = settings.batchSize();
        if (releaseLimit != null) {
            budget = Math.min(budget, releaseLimit.getAsInt());
            if (budget == 0) {
                // Keep a slow probe for missing capacity, disconnected targets and routing changes.
                long now = System.nanoTime();
                if (now - lastProbe < TimeUnit.SECONDS.toNanos(1)) {
                    return;
                }
                lastProbe = now;
                budget = 1;
            }
        }
        if (cursor == null) {
            var cutoff = store.delayedScanCutoff();
            if (cutoff.isEmpty()) {
                return;
            }
            dueThrough = cutoff.get();
        }
        // Read one lookahead row to distinguish an exhausted page from a paused cursor.
        int page = Math.min(settings.batchSize(), budget + 1);
        var candidates = store.dueDelayedTaskCandidates(dueThrough, cursor == null ? null : cursor.getNextDispatchAt(),
                cursor == null ? null : cursor.getId(), page);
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
                var result = store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DELAY_DUE, cursor, null,
                        dueThrough, null).withScope(scope));
                if (releaseLimit != null && result.isApplied()) {
                    TaskData resumed = result.getTask();
                    if ("READY".equals(resumed.getStatus()) || "RETRY_WAIT".equals(resumed.getStatus())) {
                        dispatch.accept(resumed, scope);
                        if (--budget == 0) {
                            if (candidates.size() < page && candidate == candidates.get(candidates.size() - 1)) {
                                cursor = null;
                            }
                            return;
                        }
                    }
                }
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.ERROR, "Could not release delayed Task " + cursor.getId(), failure);
            }
        }
        if (candidates.size() < page) {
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
