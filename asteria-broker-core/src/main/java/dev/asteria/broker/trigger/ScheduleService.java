package dev.asteria.broker.trigger;

import dev.asteria.broker.task.TaskService;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.ScheduleData;
import dev.asteria.storage.BrokerFencedException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Generates bounded future Occurrences and dispatches Runs after atomic database claiming. */
public final class ScheduleService implements AutoCloseable {
    private static final Duration LOAD_WINDOW = Duration.ofSeconds(10);
    private static final int MAX_OCCURRENCES_PER_SCHEDULE = 256;
    private static final int CLAIM_LIMIT = 64;
    // Only the hint horizon changes. claimWindow always limits claims to the current instant.
    private static final long IDLE_POLL_MS = 400;

    private final JdbcTaskStore store;
    private final TaskService tasks;
    private final Clock clock;
    private volatile java.util.function.BooleanSupplier permitted = () -> true;
    private final java.util.concurrent.ThreadPoolExecutor claims = new java.util.concurrent.ThreadPoolExecutor(
            4, 4, 0, TimeUnit.MILLISECONDS, new java.util.concurrent.ArrayBlockingQueue<>(CLAIM_LIMIT),
            new NamedThreads("occurrence-claim"));
    private volatile Thread scannerThread;
    private volatile Thread plannerThread;
    private final ScheduledExecutorService scanner = Executors.newScheduledThreadPool(2,
            new NamedThreads("schedule-scan"));

    public ScheduleService(JdbcTaskStore store, TaskService tasks, Clock clock) {
        this.store = Objects.requireNonNull(store);
        this.tasks = Objects.requireNonNull(tasks);
        this.clock = Objects.requireNonNull(clock);
    }

    public void start() {
        // Two recurring jobs only. A slow window refill must not stall already durable work.
        scanner.scheduleWithFixedDelay(this::planSafely, 0, 1, TimeUnit.SECONDS);
        scanner.execute(this::scanSafely);
    }

    public void permitWhile(java.util.function.BooleanSupplier permitted) {
        this.permitted = Objects.requireNonNull(permitted);
    }

    /** Runs one scan cycle; exposed for deterministic operational checks and integration tests. */
    public int scanOnce() {
        if (!permitted.getAsBoolean()) {
            return 0;
        }
        plan();
        return dispatchDue(null);
    }

    private void plan() {
        Instant now = clock.instant();
        store.consumeScheduleFeedback(CLAIM_LIMIT);
        Instant horizon = now.plus(LOAD_WINDOW);
        for (ScheduleData schedule : store.activeSchedules(horizon)) {
            Instant nextFireTime = schedule.getNextFireTime();
            if (nextFireTime == null || nextFireTime.isAfter(horizon)) {
                continue;
            }
            ScheduleConfiguration configuration = new ScheduleConfiguration(schedule.getType(), schedule.getCron(),
                    schedule.getIntervalMillis(), schedule.getTimeZone(), schedule.getInitialDelayMillis());
            ScheduleCalculator.Window window = ScheduleCalculator.calculate(configuration, nextFireTime,
                    now, horizon, MAX_OCCURRENCES_PER_SCHEDULE);
            try {
                store.saveOccurrenceWindow(schedule.getId(), nextFireTime, window.getFireTimes(),
                        window.getNextFireTime(), now, schedule.getScope());
            } catch (BrokerFencedException fenced) {
                System.getLogger(ScheduleService.class.getName()).log(System.Logger.Level.WARNING,
                        "Schedule candidate lost Bucket authorization: " + schedule.getId());
            }
        }
    }

    private int dispatchDue(java.util.concurrent.atomic.AtomicLong wake) {
        if (!permitted.getAsBoolean()) {
            return 0;
        }
        var trace = store.observations().telemetry().experiment();
        long start = trace == null ? 0 : System.nanoTime();
        Instant now = clock.instant();
        int count = wake == null
                ? store.claimDueOccurrences(now, CLAIM_LIMIT, tasks::broadcastTargets, tasks::dispatch).size()
                : store.claimWindow(now, now.plusMillis(IDLE_POLL_MS), CLAIM_LIMIT, tasks::broadcastTargets, tasks::dispatch,
                        fire -> wake.set(fire.toEpochMilli()), claims).size();
        if (trace != null) {
            trace.emit("scan", start, System.nanoTime() - start, count);
        }
        return count;
    }

    private void planSafely() {
        plannerThread = Thread.currentThread();
        try {
            if (permitted.getAsBoolean()) {
                plan();
            }
        } catch (RuntimeException failure) {
            System.getLogger(ScheduleService.class.getName()).log(System.Logger.Level.ERROR,
                    "Schedule window generation failed", failure);
        }
    }

    private void scanSafely() {
        scannerThread = Thread.currentThread();
        var wake = new java.util.concurrent.atomic.AtomicLong();
        try {
            if (dispatchDue(wake) > 0 && wake.get() == 0) {
                // A full page can hide more work. Recheck promptly even without a future hint.
                wake.set(clock.millis() + 100);
            }
        } catch (RuntimeException failure) {
            System.getLogger(ScheduleService.class.getName()).log(System.Logger.Level.ERROR,
                    "Schedule scan failed", failure);
        } finally {
            long delay = wake.get() == 0 ? IDLE_POLL_MS : Math.min(IDLE_POLL_MS, Math.max(1, wake.get() - clock.millis()));
            try {
                scanner.schedule(this::scanSafely, delay, TimeUnit.MILLISECONDS);
            } catch (java.util.concurrent.RejectedExecutionException stopped) {
                if (!scanner.isShutdown()) {
                    throw stopped;
                }
            }
        }
    }

    @Override
    public void close() {
        if (Thread.currentThread() == scannerThread || Thread.currentThread() == plannerThread) {
            throw new IllegalStateException("Schedule service close must run outside its scanner");
        }
        scanner.shutdownNow();
        try {
            ExecutorShutdown.awaitTermination(scanner, Duration.ofSeconds(15));
        } finally {
            claims.shutdown();
            ExecutorShutdown.awaitTermination(claims, Duration.ofSeconds(15));
        }
    }
}
