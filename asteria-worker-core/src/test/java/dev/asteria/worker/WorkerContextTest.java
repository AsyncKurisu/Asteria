package dev.asteria.worker;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class WorkerContextTest {
    @Test
    void registryRejectsDuplicateNamesAndKeepsExecutorInstance() {
        TaskExecutor executor = executor("orders");
        ExecutorRegistry registry = new ExecutorRegistry(List.of(executor));
        assertSame(executor, registry.find("orders").orElseThrow());
        assertThrows(IllegalArgumentException.class,
                () -> new ExecutorRegistry(List.of(executor, executor("orders"))));
        assertThrows(IllegalArgumentException.class,
                () -> new ExecutorRegistry(List.of(executor(" "))));
        assertThrows(UnsupportedOperationException.class, () -> registry.names().clear());
    }

    @Test
    void actualBoundedPoolReportsCapacityAndRejectsOverflow() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (WorkerContext context = new WorkerContext(new ExecutorRegistry(List.of(executor("orders"))), 1, 2)) {
            context.execute(() -> {
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(started.await(2, TimeUnit.SECONDS));
            context.execute(() -> {});
            context.execute(() -> {});
            assertEquals(1, context.capacity().getActiveCount());
            assertEquals(2, context.capacity().getQueuedCount());
            assertEquals(0, context.capacity().getAvailableQueueSlots());
            assertThrows(RejectedExecutionException.class, () -> context.execute(() -> {}));
            release.countDown();
        } finally {
            release.countDown();
        }
    }

    @Test
    void zeroQueueUsesConcurrencyDefaultAndCloseRejectsNewWork() {
        WorkerContext context = new WorkerContext(new ExecutorRegistry(List.of(executor("orders"))), 2, 0);
        assertEquals(2, context.getQueueCapacity());
        context.close();
        assertThrows(RejectedExecutionException.class, () -> context.execute(() -> {}));
        assertThrows(IllegalArgumentException.class,
                () -> new WorkerContext(new ExecutorRegistry(List.of(executor("orders"))), 0, 1));
    }

    static TaskExecutor executor(String name) {
        return new TaskExecutor() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public void execute(TaskContext context) {
            }
        };
    }
}
