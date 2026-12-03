package dev.asteria.common.thread;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

class ExecutorShutdownTest {
    @Test
    void interruptedWaiterStillWaitsForCompletionAndRestoresInterrupt() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        Thread waiter = new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                ExecutorShutdown.awaitTermination(executor, Duration.ofSeconds(5));
                result.complete(Thread.currentThread().isInterrupted());
            } catch (Throwable failure) {
                result.completeExceptionally(failure);
            }
        });
        try {
            executor.execute(() -> {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            executor.shutdown();
            waiter.start();
            assertThrows(TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
            release.countDown();
            assertTrue(result.get(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            executor.shutdownNow();
            waiter.join(3000);
        }
    }

    @Test
    void unfinishedDatabaseWorkFailsTheShutdownDeadline() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            executor.execute(() -> {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            executor.shutdown();
            IllegalStateException failure = assertThrows(IllegalStateException.class,
                    () -> ExecutorShutdown.awaitTermination(executor, Duration.ofMillis(50)));
            assertTrue(failure.getMessage().contains("did not terminate"));
            assertFalse(executor.isTerminated());
            release.countDown();
            ExecutorShutdown.awaitTermination(executor, Duration.ofSeconds(3));
            assertTrue(executor.isTerminated());
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }
}
