package dev.asteria.remote;

import dev.asteria.protocol.*;
import dev.asteria.protocol.payload.DispatchAck;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class PendingRequestRegistryTest {
    @Test
    void closeCannotOvertakeAnInFlightCompletionSubmission() throws Exception {
        ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1);
        ExecutorService callbacks = Executors.newSingleThreadExecutor();
        ExecutorService racing = Executors.newFixedThreadPool(2);
        CountDownLatch enqueueEntered = new CountDownLatch(1);
        CountDownLatch allowEnqueue = new CountDownLatch(1);
        CountDownLatch closeStarted = new CountDownLatch(1);
        Executor controlled = command -> {
            enqueueEntered.countDown();
            try {
                if (!allowEnqueue.await(3, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("enqueue not released");
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(exception);
            }
            callbacks.execute(command);
        };
        PendingRequestRegistry registry = new PendingRequestRegistry(deadlines, controlled);
        try {
            var result = registry.register(1, MessageType.DISPATCH_ACK, Duration.ofSeconds(10));
            Future<?> response = racing.submit(() -> registry.receive(
                    new ProtocolMessage(3, MessageType.DISPATCH_ACK, 1, new DispatchAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", true, null))));
            assertTrue(enqueueEntered.await(2, TimeUnit.SECONDS));
            Future<?> closing = racing.submit(() -> {
                closeStarted.countDown();
                registry.close();
                callbacks.shutdown();
            });
            assertTrue(closeStarted.await(2, TimeUnit.SECONDS));
            try {
                assertThrows(TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
            } finally {
                allowEnqueue.countDown();
            }
            response.get(2, TimeUnit.SECONDS);
            closing.get(2, TimeUnit.SECONDS);
            assertTrue(((DispatchAck) result.get(2, TimeUnit.SECONDS).getPayload()).isAccepted());
            assertEquals(0, registry.size());
        } finally {
            allowEnqueue.countDown();
            registry.close();
            deadlines.shutdownNow();
            callbacks.shutdownNow();
            racing.shutdownNow();
        }
    }

    @Test
    void completionCancellationAndCloseRemoveTimers() throws Exception {
        ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1);
        deadlines.setRemoveOnCancelPolicy(true);
        ExecutorService callbacks = Executors.newSingleThreadExecutor();
        PendingRequestRegistry registry = new PendingRequestRegistry(deadlines, callbacks);
        try {
            var cancelled = registry.register(1, MessageType.DISPATCH_ACK, Duration.ofHours(1));
            cancelled.cancel(false);
            assertEquals(0, registry.size());
            assertEquals(0, deadlines.getQueue().size());
            var closed = registry.register(2, MessageType.DISPATCH_ACK, Duration.ofHours(1));
            registry.close();
            assertThrows(ExecutionException.class, () -> closed.get(2, TimeUnit.SECONDS));
            assertEquals(0, deadlines.getQueue().size());
            assertThrows(IllegalStateException.class,
                    () -> registry.register(3, MessageType.DISPATCH_ACK, Duration.ofSeconds(1)));
        } finally {
            registry.close();
            deadlines.shutdownNow();
            callbacks.shutdownNow();
        }
    }
}
