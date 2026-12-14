package dev.asteria.worker;

import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.*;
import dev.asteria.remote.RpcServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRuntimeTest {
    @Test
    void registersWithBothBrokersAndRegistersAgainAfterBrokerRestart() throws Exception {
        AtomicInteger registrationsA = new AtomicInteger();
        AtomicInteger registrationsB = new AtomicInteger();
        AtomicInteger heartbeats = new AtomicInteger();
        try (RpcServer first = broker(0, registrationsA, heartbeats);
             RpcServer second = broker(0, registrationsB, heartbeats)) {
            first.start();
            second.start();
            InetSocketAddress address = first.address();
            try (WorkerRuntime worker = runtime(List.of(address, second.address()))) {
                worker.start();
                await(() -> registrationsA.get() == 1 && registrationsB.get() == 1
                        && worker.registeredBrokerCount() == 2 && heartbeats.get() >= 4);
                first.close();
                await(() -> worker.registeredBrokerCount() == 1);
                int before = heartbeats.get();
                await(() -> heartbeats.get() > before);
                try (RpcServer restarted = broker(address.getPort(), registrationsA, heartbeats)) {
                    restarted.start();
                    await(() -> registrationsA.get() == 2 && worker.registeredBrokerCount() == 2);
                    assertEquals(1, registrationsB.get());
                }
            }
            await(() -> second.connections().size() == 0);
        }
    }

    @Test
    void rejectedHeartbeatRequiresNewRegistrationAndUnknownExecutorIsRejected() throws Exception {
        AtomicInteger registrations = new AtomicInteger();
        AtomicInteger heartbeats = new AtomicInteger();
        try (RpcServer broker = new RpcServer(new InetSocketAddress("127.0.0.1", 0), (connection, request) -> {
            if (request.getType() == MessageType.REGISTER) {
                registrations.incrementAndGet();
                return CompletableFuture.completedFuture(new RegisterAck(true, null, "app", "broker"));
            }
            return CompletableFuture.completedFuture(new HeartbeatAck(heartbeats.incrementAndGet() != 1, null));
        })) {
            broker.start();
            try (WorkerRuntime worker = runtime(List.of(broker.address()))) {
                worker.start();
                await(() -> registrations.get() >= 2 && worker.registeredBrokerCount() == 1);
                DispatchAck result = (DispatchAck) broker.connections().snapshot().get(0)
                        .request(MessageType.DISPATCH_TASK,
                                new DispatchTask("j", "t", "550e8400-e29b-41d4-a716-446655440000", 1, "unknown", null, 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30)), Duration.ofSeconds(2))
                        .get().getPayload();
                assertFalse(result.isAccepted());
            }
        }
    }

    @Test
    void heartbeatTimeoutKeepsBindingAndDoesNotRegisterAgain() throws Exception {
        AtomicInteger registrations = new AtomicInteger();
        AtomicInteger heartbeats = new AtomicInteger();
        try (RpcServer broker = new RpcServer(new InetSocketAddress("127.0.0.1", 0), (connection, request) -> {
            if (request.getType() == MessageType.REGISTER) {
                registrations.incrementAndGet();
                return CompletableFuture.completedFuture(new RegisterAck(true, null, "app", "broker"));
            }
            heartbeats.incrementAndGet();
            return new CompletableFuture<>();
        })) {
            broker.start();
            try (WorkerRuntime worker = runtime(List.of(broker.address()))) {
                worker.start();
                await(() -> heartbeats.get() >= 2);
                assertEquals(1, registrations.get());
                assertEquals(1, worker.registeredBrokerCount());
                CancelResult result = (CancelResult) broker.connections().snapshot().get(0)
                        .request(MessageType.CANCEL_TASK, new CancelTask("job", "t",
                                "550e8400-e29b-41d4-a716-446655440000", 1, "1", CancelReason.TIMEOUT),
                                Duration.ofSeconds(2)).get().getPayload();
                assertEquals(CancelStatus.NOT_FOUND, result.getStatus());
            }
        }
    }

    private static WorkerRuntime runtime(List<InetSocketAddress> brokers) {
        WorkerContext context = new WorkerContext(
                new ExecutorRegistry(List.of(WorkerContextTest.executor("orders"))), 2, 3);
        return new WorkerRuntime("worker", "orders-app", "localhost", 0, Map.of("region", Set.of("east")),
                context, brokers, Duration.ofMillis(50), Duration.ofMillis(50), Duration.ofSeconds(1));
    }

    private static RpcServer broker(int port, AtomicInteger registrations, AtomicInteger heartbeats) {
        AtomicLong lastSequence = new AtomicLong();
        return new RpcServer(new InetSocketAddress("127.0.0.1", port), (connection, request) -> {
            if (request.getType() == MessageType.REGISTER) {
                Register registration = (Register) request.getPayload();
                assertEquals("orders-app", registration.getAppName());
                assertEquals(Set.of("orders"), registration.getExecutorNames());
                assertEquals(Map.of("region", Set.of("east")), registration.getTags());
                assertEquals(3, registration.getQueueCapacity());
                registrations.incrementAndGet();
                return CompletableFuture.completedFuture(new RegisterAck(true, null, "app", "broker"));
            }
            Heartbeat heartbeat = (Heartbeat) request.getPayload();
            assertEquals(0, heartbeat.getActiveCount());
            assertEquals(3, heartbeat.getAvailableQueueSlots());
            var snapshot = heartbeat.getMetrics();
            assertNotNull(snapshot);
            long sequence = snapshot.path("sequence").asLong();
            assertEquals(lastSequence.getAndSet(sequence) + 1, sequence);
            assertEquals(0, snapshot.path("sampleCount").asInt(-1));
            heartbeats.incrementAndGet();
            return CompletableFuture.completedFuture(new HeartbeatAck(true, null));
        });
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "Condition not met before deadline");
    }
}
