package dev.asteria.broker.task;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.RecoveryCandidate;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Independently scans current expired grants; normal Task maintenance handles resulting retry waits. */
public final class RecoveryScanner implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(RecoveryScanner.class.getName());
    private final JdbcTaskStore store;
    private final BucketActivity activity;
    private final long intervalMillis;
    private final int batchSize;
    private final ScheduledExecutorService executor;
    private volatile BooleanSupplier permitted = () -> true;
    private volatile boolean closed;
    private boolean started;
    private volatile Thread scannerThread;

    public RecoveryScanner(JdbcTaskStore store, BucketActivity activity, Duration interval, int batchSize) {
        this.store = Objects.requireNonNull(store);
        this.activity = Objects.requireNonNull(activity);
        try {
            if (interval == null || interval.toMillis() < 1) {
                throw new IllegalArgumentException("Recovery scan interval must be at least one millisecond");
            }
            intervalMillis = interval.toMillis();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Recovery scan interval exceeds millisecond range", overflow);
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("Recovery batch size must be positive");
        }
        this.batchSize = batchSize;
        executor = Executors.newSingleThreadScheduledExecutor(new NamedThreads("broker-recovery"));
    }

    public void permitWhile(BooleanSupplier permitted) {
        this.permitted = Objects.requireNonNull(permitted);
    }

    /** Starts one fixed-delay scan thread; repeated starts are harmless until closed. */
    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("Recovery scanner is closed");
        }
        if (!started) {
            executor.scheduleWithFixedDelay(this::scanSafely, 0, intervalMillis, TimeUnit.MILLISECONDS);
            started = true;
        }
    }

    /** Applies at most one configured batch, revalidating readiness before each candidate. */
    public int runOnce() {
        if (closed || !permitted.getAsBoolean()) {
            return 0;
        }
        int applied = 0;
        for (RecoveryCandidate candidate : store.expiredAttempts(batchSize)) {
            if (closed || !permitted.getAsBoolean()) {
                break;
            }
            try (BucketActivity.Activity ignored = activity.begin(candidate.getBucketId())) {
                if (store.applyTaskEvent(candidate.getEvent()).isApplied()) {
                    applied++;
                }
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.ERROR, "Recovery candidate failed", failure);
            }
        }
        return applied;
    }

    private void scanSafely() {
        scannerThread = Thread.currentThread();
        try {
            runOnce();
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.ERROR, "Recovery scan failed", failure);
        }
    }

    /** Stops and joins recovery before Task resources may be released. */
    @Override
    public void close() {
        if (Thread.currentThread() == scannerThread) {
            throw new IllegalStateException("Recovery scanner must be closed outside its scan thread");
        }
        synchronized (this) {
            closed = true;
            executor.shutdownNow();
        }
        ExecutorShutdown.awaitTermination(executor, Duration.ofSeconds(15));
    }
}
