package dev.asteria.broker.worker;

import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.*;
import dev.asteria.remote.Connection;
import dev.asteria.remote.RpcClient;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.RegistrationStore;
import dev.asteria.storage.WorkerRegistration;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRegistryTest {
    @Test
    void registrationBindsIdentityAndOfflineDoesNotAffectAnotherBroker() throws Exception {
        MemoryStore store = new MemoryStore();
        try (WorkerRegistry registry = new WorkerRegistry("a", store, Clock.systemUTC(),
                Duration.ofSeconds(2), Duration.ofMillis(20));
             RpcServer server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), registry)) {
            server.start();
            try (RpcClient client = client(server); RpcClient other = client(server)) {
                client.start();
                other.start();
                await(() -> client.connection().isPresent() && other.connection().isPresent());
                Connection connection = client.connection().orElseThrow();
                Heartbeat beat = new Heartbeat("w", 1, 1, 2, Instant.now());
                assertFalse(((HeartbeatAck) connection.request(MessageType.HEARTBEAT, beat, Duration.ofSeconds(2))
                        .get().getPayload()).isAccepted());
                assertTrue(((RegisterAck) connection.request(MessageType.REGISTER, registration("w"), Duration.ofSeconds(2))
                        .get().getPayload()).isAccepted());
                assertFalse(((RegisterAck) other.connection().orElseThrow().request(MessageType.REGISTER,
                        registration("w"), Duration.ofSeconds(2)).get().getPayload()).isAccepted());
                assertFalse(((RegisterAck) connection.request(MessageType.REGISTER, registration("changed"), Duration.ofSeconds(2))
                        .get().getPayload()).isAccepted());
                assertTrue(((HeartbeatAck) connection.request(MessageType.HEARTBEAT, beat, Duration.ofSeconds(2))
                        .get().getPayload()).isAccepted());
                assertEquals(1, registry.onlineWorkers().get(0).getActiveCount());
                assertFalse(((HeartbeatAck) other.connection().orElseThrow().request(MessageType.HEARTBEAT,
                        beat, Duration.ofSeconds(2)).get().getPayload()).isAccepted());
                assertFalse(((HeartbeatAck) connection.request(MessageType.HEARTBEAT,
                        new Heartbeat("w", 10, 1, 2, Instant.now()), Duration.ofSeconds(2)).get().getPayload()).isAccepted());
                store.online.put("b/w", true);
                client.close();
                await(() -> registry.onlineWorkers().isEmpty() && Boolean.FALSE.equals(store.online.get("a/w")));
                assertTrue(store.online.get("b/w"));
            }
        }
    }

    @Test
    void heartbeatExpirationRetainsBindingAndHeartbeatRestoresCandidacy() throws Exception {
        MemoryStore store = new MemoryStore();
        try (WorkerRegistry registry = new WorkerRegistry("a", store, Clock.systemUTC(),
                Duration.ofMillis(100), Duration.ofMillis(10));
             RpcServer server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), registry)) {
            server.start();
            try (RpcClient client = client(server); RpcClient other = client(server)) {
                client.start();
                other.start();
                await(() -> client.connection().isPresent() && other.connection().isPresent());
                Connection connection = client.connection().orElseThrow();
                assertTrue(((RegisterAck) connection.request(MessageType.REGISTER, registration("w"), Duration.ofSeconds(2))
                        .get().getPayload()).isAccepted());
                Connection registered = registry.connection("w").orElseThrow();
                WorkerRegistry.RegisteredWorker snapshot = registry.workersSnapshot().get(0);
                assertTrue(snapshot.isOnline());
                await(() -> Boolean.FALSE.equals(store.online.get("a/w")));
                assertTrue(snapshot.isOnline(), "Snapshots must not mutate after capture");
                assertTrue(registry.workersSnapshot().stream().noneMatch(WorkerRegistry.RegisteredWorker::isOnline));
                assertTrue(registry.onlineWorkers().isEmpty());
                assertTrue(registry.isBound(registered, "w"));
                assertFalse(((RegisterAck) other.connection().orElseThrow().request(MessageType.REGISTER,
                        registration("w"), Duration.ofSeconds(2)).get().getPayload()).isAccepted());
                assertFalse(((RegisterAck) connection.request(MessageType.REGISTER, registration("changed"),
                        Duration.ofSeconds(2)).get().getPayload()).isAccepted());
                assertTrue(((HeartbeatAck) connection.request(MessageType.HEARTBEAT,
                        new Heartbeat("w", 0, 0, 3, Instant.now().plusSeconds(3600)), Duration.ofSeconds(2))
                        .get().getPayload()).isAccepted());
                assertTrue(store.online.get("a/w"));
                assertFalse(registry.onlineWorkers().isEmpty());
                client.close();
                await(() -> !registry.isBound(registered, "w"));
            }
        }
    }

    @Test
    void offlinePersistenceFailureIsRetriedAndSuccessfulExpiryIsNotRepeated() throws Exception {
        MemoryStore store = new MemoryStore();
        store.offlineFailures.set(1);
        try (WorkerRegistry registry = new WorkerRegistry("a", store, Clock.systemUTC(),
                Duration.ofMillis(100), Duration.ofMillis(10));
             RpcServer server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), registry)) {
            server.start();
            try (RpcClient client = client(server)) {
                client.start();
                await(() -> client.connection().isPresent());
                assertTrue(((RegisterAck) client.connection().orElseThrow().request(MessageType.REGISTER,
                        registration("w"), Duration.ofSeconds(2)).get().getPayload()).isAccepted());
                await(() -> Boolean.FALSE.equals(store.online.get("a/w")));
                assertEquals(2, store.offlineCalls.get());
                Thread.sleep(100);
                assertEquals(2, store.offlineCalls.get());
            }
        }
    }

    private static RpcClient client(RpcServer server) {
        return new RpcClient(server.address(), (connection, request) -> CompletableFuture.failedFuture(
                new IllegalArgumentException("No Worker business requests in this test")), Duration.ofMillis(20));
    }

    private static Register registration(String id) {
        return new Register(id, "app", "localhost", 0, Set.of("orders"), Map.of(), 2, 3);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean());
    }

    static final class MemoryStore implements RegistrationStore {
        final Map<String, Boolean> online = new ConcurrentHashMap<>();
        final AtomicInteger offlineCalls = new AtomicInteger();
        final AtomicInteger offlineFailures = new AtomicInteger();

        @Override
        public String register(String broker, WorkerRegistration worker, Instant time) {
            online.put(broker + "/" + worker.getWorkerId(), true);
            return "application";
        }

        @Override
        public void heartbeat(String broker, String worker, int active, int queued, int available, Instant time) {
            online.put(broker + "/" + worker, true);
        }

        @Override
        public void offline(String broker, String worker, Instant time) {
            offlineCalls.incrementAndGet();
            if (offlineFailures.getAndUpdate(value -> Math.max(0, value - 1)) > 0) {
                throw new IllegalStateException("Injected offline failure");
            }
            online.put(broker + "/" + worker, false);
        }

        @Override
        public void offlineBroker(String broker, Instant time) {
            online.replaceAll((key, value) -> key.startsWith(broker + "/") ? false : value);
        }

        @Override
        public Map<String, Boolean> enabledWorkers(List<String> ids) {
            Map<String, Boolean> enabled = new java.util.HashMap<>();
            ids.forEach(id -> enabled.put(id, true));
            return enabled;
        }

        @Override
        public void setEnabled(String id, boolean enabled) {
            throw new UnsupportedOperationException("This lifecycle fixture does not change eligibility");
        }
    }
}
