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

    private final JdbcTaskStore store;
    private final TaskService tasks;
    private final Clock clock;
    private volatile java.util.function.BooleanSupplier permitted = () -> true;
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
        scanner.scheduleWithFixedDelay(this::scanSafely, 0, 100, TimeUnit.MILLISECONDS);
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
        return dispatchDue();
    }

    private void plan() {
        Instant now = clock.instant();
        store.consumeScheduleFeedback(CLAIM_LIMIT);
        Instant horizon = now.plus(LOAD_WINDOW);
        for (ScheduleData schedule : store.activeSchedules()) {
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

    private int dispatchDue() {
        if (!permitted.getAsBoolean()) {
            return 0;
        }
        var trace = store.observations().telemetry().experiment();
        long start = trace == null ? 0 : System.nanoTime();
        int count = store.claimDueOccurrences(clock.instant(), CLAIM_LIMIT, tasks::broadcastTargets,
                tasks::dispatch).size();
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
        try {
            dispatchDue();
        } catch (RuntimeException failure) {
            System.getLogger(ScheduleService.class.getName()).log(System.Logger.Level.ERROR,
                    "Schedule scan failed", failure);
        }
    }

    @Override
    public void close() {
        if (Thread.currentThread() == scannerThread || Thread.currentThread() == plannerThread) {
            throw new IllegalStateException("Schedule service close must run outside its scanner");
        }
        scanner.shutdownNow();
        ExecutorShutdown.awaitTermination(scanner, Duration.ofSeconds(15));
    }
}
