package dev.asteria.broker.worker;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.worker.selection.AdaptiveSettings;
import dev.asteria.broker.worker.selection.AdmissionSettings;
import dev.asteria.broker.worker.selection.DispatchOptions;
import dev.asteria.broker.worker.selection.WorkerSelectionService;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.Heartbeat;
import dev.asteria.protocol.payload.HeartbeatAck;
import dev.asteria.protocol.payload.Register;
import dev.asteria.protocol.payload.RegisterAck;
import dev.asteria.remote.Connection;
import dev.asteria.remote.RpcClient;
import dev.asteria.remote.RpcServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static dev.asteria.broker.worker.selection.WorkerSelectionService.DelayReason.CAPACITY_SNAPSHOT_UNAVAILABLE;
import static dev.asteria.broker.worker.selection.WorkerSelectionService.DelayReason.TEMPORARILY_OVERLOADED;
import static dev.asteria.broker.worker.selection.WorkerSelectionService.Outcome.ADMIT;
import static dev.asteria.broker.worker.selection.WorkerSelectionService.Outcome.DELAY;
import static dev.asteria.broker.worker.selection.WorkerSelectionService.Outcome.NO_ELIGIBLE_WORKER;
import static org.junit.jupiter.api.Assertions.*;

class WorkerAdmissionTest {
    private static final ExecutorConfiguration ORDINARY = new ExecutorConfiguration("app", "orders", null);

    @Test
    void requiresCapacityAndBothUtilizationsStrictlyBelowTheirThresholds() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Connection first = fixture.register("first", 10, 20);
            Connection second = fixture.register("second", 10, 20);

            heartbeat(first, "first", 9, 0, 20);
            heartbeat(second, "second", 8, 17, 20);
            assertDelay(fixture.select(ORDINARY, null), TEMPORARILY_OVERLOADED);

            heartbeat(second, "second", 8, 16, 20);
            assertAdmitted(fixture.select(ORDINARY, null), "second");

            heartbeat(first, "first", 10, 20, 20);
            heartbeat(second, "second", 10, 20, 20);
            assertDelay(fixture.select(ORDINARY, null), TEMPORARILY_OVERLOADED);

            heartbeat(first, "first", 0, 0, 20);
            assertAdmitted(fixture.select(ORDINARY, null), "first");
        }
    }

    @Test
    void preservesAppointAndBroadcastTargetIdentityThroughAdmission() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Connection target = fixture.register("target", 2, 2);
            Connection other = fixture.register("other", 2, 2);
            heartbeat(target, "target", 2, 2, 2);
            heartbeat(other, "other", 0, 0, 2);
            assertEquals(List.of("other", "target"), fixture.selection.broadcastTargetIds(ORDINARY));

            assertDelay(fixture.select(appointed("target"), null), TEMPORARILY_OVERLOADED);
            assertDelay(fixture.select(appointed("other"), "target"), TEMPORARILY_OVERLOADED);
            assertEquals(NO_ELIGIBLE_WORKER, fixture.select(appointed("unknown"), null).getOutcome());
            assertEquals(NO_ELIGIBLE_WORKER, fixture.select(ORDINARY, "unknown").getOutcome());
            assertEquals(NO_ELIGIBLE_WORKER,
                    fixture.select(new ExecutorConfiguration("different-app", "orders", null), null).getOutcome());

            heartbeat(target, "target", 0, 0, 2);
            assertAdmitted(fixture.select(appointed("target"), null), "target");
            assertAdmitted(fixture.select(appointed("other"), "target"), "target");
        }
    }

    @Test
    void admissionRequiresAFreshBasicHeartbeatAndRechecksCurrentCapacityBeforeDispatch() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Connection target = fixture.register("target", 2, 2);
            assertDelay(fixture.select(ORDINARY, null), CAPACITY_SNAPSHOT_UNAVAILABLE);
            heartbeat(target, "target", 0, 0, 2);
            var worker = fixture.select(ORDINARY, null).getWorker();
            assertNotNull(worker);
            assertNull(worker.getMetrics());
            assertTrue(fixture.selection.connectionForAdmission(worker).isPresent());

            fixture.time.set(Duration.ofSeconds(9).toNanos() - 1);
            assertAdmitted(fixture.select(ORDINARY, null), "target");
            fixture.time.incrementAndGet();
            assertDelay(fixture.select(ORDINARY, null), CAPACITY_SNAPSHOT_UNAVAILABLE);
            assertTrue(fixture.selection.connectionForAdmission(worker).isEmpty());

            Connection other = fixture.register("other", 2, 2);
            heartbeat(other, "other", 0, 0, 2);
            assertAdmitted(fixture.select(ORDINARY, null), "other");

            heartbeat(target, "target", 0, 0, 2);
            assertTrue(fixture.selection.connectionForAdmission(worker).isPresent());
            heartbeat(target, "target", 2, 0, 2);
            assertTrue(fixture.selection.connectionForAdmission(worker).isEmpty());

            register(target, "target", 2, 2);
            assertDelay(fixture.select(appointed("target"), null), CAPACITY_SNAPSHOT_UNAVAILABLE);
            heartbeat(target, "target", 0, 0, 2);
            assertAdmitted(fixture.select(appointed("target"), null), "target");
            assertTrue(fixture.selection.connectionForAdmission(worker).isEmpty());
        }
    }

    @Test
    void zeroQueueUsesRunningCapacityAndLegacySelectionStillAllowsQueueing() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Connection noQueue = fixture.register("no-queue", 1, 0);
            Connection legacy = fixture.register("legacy", 1, 1);
            heartbeat(noQueue, "no-queue", 0, 0, 0);
            assertAdmitted(fixture.select(appointed("no-queue"), null), "no-queue");
            heartbeat(noQueue, "no-queue", 1, 0, 0);
            assertDelay(fixture.select(appointed("no-queue"), null), TEMPORARILY_OVERLOADED);

            heartbeat(legacy, "legacy", 1, 0, 1);
            assertDelay(fixture.select(appointed("legacy"), null), TEMPORARILY_OVERLOADED);
            assertEquals("legacy", fixture.selection.select(appointed("legacy")).orElseThrow()
                    .getRegistration().getWorkerId());
        }
    }

    @Test
    void validatesThresholdsAndFreshnessInterval() {
        assertTrue(AdmissionSettings.defaults().isEnabled());
        assertFalse(new AdmissionSettings(false, 1, 1, Duration.ofMillis(1)).isEnabled());
        for (double invalid : new double[]{0, -0.1, 1.01, Double.NaN, Double.POSITIVE_INFINITY}) {
            assertThrows(IllegalArgumentException.class,
                    () -> new AdmissionSettings(true, invalid, 0.85, Duration.ofSeconds(9)));
            assertThrows(IllegalArgumentException.class,
                    () -> new AdmissionSettings(true, 0.9, invalid, Duration.ofSeconds(9)));
        }
        for (Duration invalid : List.of(Duration.ZERO, Duration.ofNanos(-1), Duration.ofSeconds(Long.MAX_VALUE))) {
            assertThrows(IllegalArgumentException.class,
                    () -> new AdmissionSettings(true, 0.9, 0.85, invalid));
        }
    }

    private static void assertAdmitted(WorkerSelectionService.Selection selection, String workerId) {
        assertEquals(ADMIT, selection.getOutcome());
        assertEquals(workerId, selection.getWorker().getRegistration().getWorkerId());
    }

    private static void assertDelay(WorkerSelectionService.Selection selection,
                                    WorkerSelectionService.DelayReason reason) {
        assertEquals(DELAY, selection.getOutcome());
        assertEquals(reason, selection.getDelayReason());
        assertNull(selection.getWorker());
    }

    private static ExecutorConfiguration appointed(String workerId) {
        return new ExecutorConfiguration("app", "orders", null,
                new DispatchOptions(DispatchOptions.APPOINT, null, workerId, List.of()));
    }

    private static void heartbeat(Connection connection, String id, int active, int queued, int capacity)
            throws Exception {
        var payload = new Heartbeat(id, active, queued, capacity - queued, Instant.EPOCH);
        var ack = (HeartbeatAck) connection.request(MessageType.HEARTBEAT, payload, Duration.ofSeconds(2))
                .get().getPayload();
        assertTrue(ack.isAccepted());
    }

    private static void register(Connection connection, String id, int concurrency, int queue) throws Exception {
        var payload = new Register(id, "app", "localhost", 0, Set.of("orders"), Map.of(), concurrency, queue);
        var ack = (RegisterAck) connection.request(MessageType.REGISTER, payload, Duration.ofSeconds(2))
                .get().getPayload();
        assertTrue(ack.isAccepted());
    }

    private static final class Fixture implements AutoCloseable {
        private final AtomicLong time = new AtomicLong();
        private final WorkerRegistry registry = new WorkerRegistry("a", new WorkerRegistryTest.MemoryStore(),
                Clock.systemUTC(), Duration.ofSeconds(30), Duration.ofSeconds(1), time::get);
        private final RpcServer server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), registry);
        private final WorkerSelectionService selection = new WorkerSelectionService(registry,
                AdaptiveSettings.defaults(), AdmissionSettings.defaults());
        private final List<RpcClient> clients = new ArrayList<>();

        private Fixture() throws Exception {
            server.start();
        }

        private Connection register(String id, int concurrency, int queue) throws Exception {
            var client = new RpcClient(server.address(), (connection, request) -> CompletableFuture.failedFuture(
                    new IllegalStateException("Only Broker routes are evaluated")), Duration.ofMillis(20));
            clients.add(client);
            client.start();
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (client.connection().isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            Connection connection = client.connection().orElseThrow();
            WorkerAdmissionTest.register(connection, id, concurrency, queue);
            return connection;
        }

        private WorkerSelectionService.Selection select(ExecutorConfiguration configuration, String fixedTarget) {
            return selection.selectForDispatch(configuration, fixedTarget);
        }

        @Override
        public void close() {
            try {
                clients.forEach(RpcClient::close);
            } finally {
                try {
                    server.close();
                } finally {
                    registry.close();
                }
            }
        }
    }
}
