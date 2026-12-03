package dev.asteria.common.thread;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/** Waits for interrupted database work before its owning resources are released. */
public final class ExecutorShutdown {
    private ExecutorShutdown() {
    }

    /** Preserves interruption, but still waits up to the given shutdown bound. */
    public static void awaitTermination(ExecutorService executor, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        boolean interrupted = false;
        try {
            while (!executor.isTerminated()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new IllegalStateException("Database maintenance did not terminate within " + timeout);
                }
                try {
                    if (!executor.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
                        throw new IllegalStateException("Database maintenance did not terminate within " + timeout);
                    }
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
