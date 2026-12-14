package dev.asteria.worker;

import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.*;
import dev.asteria.remote.RpcServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class LeaseRenewalWorkerTest {
    @Test
    void brokerFencingStopsRenewalAndFinalReportRetriesWithoutInterruptingHandler() throws Exception {
        try (Harness harness = new Harness(1, Duration.ofMillis(100))) {
            harness.terminalRejectionCode = "BROKER_FENCED";
            harness.reply = renewal -> CompletableFuture.completedFuture(new LeaseRenewAck(
                    renewal.getTaskId(), renewal.getExecutionId(), renewal.getAttemptNo(),
                    renewal.getFencingToken(), renewal.getRenewSeq(), ReportDisposition.REJECTED,
                    null, null, "Broker authorization lost", "BROKER_FENCED"));
            harness.start.complete(null);
            assertTrue(harness.dispatch("broker-fenced", 300L).isAccepted());
            assertNotNull(harness.renewals.poll(3, TimeUnit.SECONDS));
            assertNull(harness.renewals.poll(300, TimeUnit.MILLISECONDS));
            assertEquals(1, harness.context.capacity().getActiveCount(),
                    "Bucket loss does not prove or force Handler exit");
            harness.exit.countDown();
            assertEquals(MessageType.TASK_SUCCESS, harness.finished.poll(3, TimeUnit.SECONDS));
            assertNull(harness.finished.poll(300, TimeUnit.MILLISECONDS),
                    "A fully correlated BROKER_FENCED response is not retried");
            long before = harness.heartbeat.get().getMetrics().path("sequence").asLong();
            await(() -> harness.heartbeat.get().getMetrics().path("sequence").asLong() > before);
            assertEquals(0, harness.heartbeat.get().getMetrics().path("sampleCount").asInt(-1),
                    "A known loss of authority cannot count as a successful sample");
        }
    }

    @Test
    void renewsOnlyRunningAndStopsAfterCompletionAndCancellation() throws Exception {
        try (Harness harness = new Harness(1, Duration.ofSeconds(1))) {
            assertTrue(harness.dispatch("first", 300L).isAccepted());
            assertNull(harness.renewals.poll(150, TimeUnit.MILLISECONDS), "STARTING cannot renew");
            harness.start.complete(null);
            LeaseRenew first = harness.renewals.poll(3, TimeUnit.SECONDS);
            assertNotNull(first);
            assertEquals(1, first.getRenewSeq());
            assertEquals("1", first.getFencingToken());
            LeaseRenew second = harness.renewals.poll(3, TimeUnit.SECONDS);
            assertEquals(2, second.getRenewSeq());
            harness.exit.countDown();
            assertNotNull(harness.finished.poll(3, TimeUnit.SECONDS));
            harness.renewals.clear();
            assertNull(harness.renewals.poll(250, TimeUnit.MILLISECONDS), "Finished Handler cannot renew");
        }
        try (Harness harness = new Harness(1, Duration.ofSeconds(1))) {
            harness.start.complete(null);
            harness.dispatch("cancel", 300L);
            assertNotNull(harness.renewals.poll(3, TimeUnit.SECONDS));
            CancelResult result = (CancelResult) harness.broker.connections().snapshot().get(0).request(
                    MessageType.CANCEL_TASK, new CancelTask("job", "cancel", Harness.identity("cancel"),
                            1, "1", CancelReason.TIMEOUT), Duration.ofSeconds(1)).get(2, TimeUnit.SECONDS).getPayload();
            assertEquals(CancelStatus.ACCEPTED, result.getStatus());
            assertNotNull(harness.finished.poll(3, TimeUnit.SECONDS));
            harness.renewals.clear();
            assertNull(harness.renewals.poll(250, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void timeoutRetriesSameSequenceAndRejectedRenewalDoesNotInterruptHandler() throws Exception {
        try (Harness harness = new Harness(1, Duration.ofMillis(80))) {
            AtomicInteger requests = new AtomicInteger();
            harness.reply = renewal -> {
                int number = requests.incrementAndGet();
                if (number == 1) {
                    return new CompletableFuture<>();
                }
                return CompletableFuture.completedFuture(Harness.ack(renewal,
                        number == 2 ? ReportDisposition.DUPLICATE : ReportDisposition.REJECTED));
            };
            harness.start.complete(null);
            assertTrue(harness.dispatch("retry", 150L).isAccepted());
            assertEquals(1, harness.renewals.poll(3, TimeUnit.SECONDS).getRenewSeq());
            assertEquals(1, harness.renewals.poll(3, TimeUnit.SECONDS).getRenewSeq());
            assertEquals(2, harness.renewals.poll(3, TimeUnit.SECONDS).getRenewSeq());
            assertNull(harness.renewals.poll(200, TimeUnit.MILLISECONDS));
            assertEquals(1, harness.context.capacity().getActiveCount(), "Rejection must not interrupt the Handler");
            harness.exit.countDown();
            assertEquals(MessageType.TASK_SUCCESS, harness.finished.poll(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentHandlersKeepOnePendingRenewalEachAndIgnoreLateAcks() throws Exception {
        try (Harness harness = new Harness(8, Duration.ofSeconds(2))) {
            var replies = new LinkedBlockingQueue<CompletableFuture<LeaseRenewAck>>();
            harness.reply = renewal -> {
                var reply = new CompletableFuture<LeaseRenewAck>();
                replies.add(reply);
                return reply;
            };
            harness.start.complete(null);
            for (int index = 0; index < 8; index++) {
                assertTrue(harness.dispatch("parallel-" + index, 150L).isAccepted());
            }
            var received = new java.util.ArrayList<LeaseRenew>();
            for (int index = 0; index < 8; index++) {
                received.add(harness.renewals.poll(3, TimeUnit.SECONDS));
            }
            assertFalse(received.contains(null));
            assertEquals(8, received.stream().map(LeaseRenew::getTaskId).distinct().count());
            assertNull(harness.renewals.poll(200, TimeUnit.MILLISECONDS), "Pending request cannot overlap");
            harness.exit.countDown();
            for (int index = 0; index < 8; index++) {
                assertEquals(MessageType.TASK_SUCCESS, harness.finished.poll(3, TimeUnit.SECONDS));
                replies.remove().complete(Harness.ack(received.get(index), ReportDisposition.APPLIED));
            }
            assertNull(harness.renewals.poll(200, TimeUnit.MILLISECONDS), "Late ACK cannot restore renewal");
        }
    }

    @Test
    void missingMetadataAndOneMillisecondLeaseAreRejected() throws Exception {
        try (Harness harness = new Harness(1, Duration.ofSeconds(1))) {
            harness.start.complete(null);
            assertFalse(harness.dispatch("too-small", 1L).isAccepted());
            assertThrows(IllegalArgumentException.class, () -> harness.dispatch("legacy", null));
            assertNull(harness.renewals.poll(150, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void reconnectDoesNotMigrateOldRenewalsAndMismatchedAckStopsWithoutInterrupting() throws Exception {
        try (Harness harness = new Harness(1, Duration.ofSeconds(1))) {
            harness.start.complete(null);
            harness.dispatch("connection", 150L);
            assertNotNull(harness.renewals.poll(3, TimeUnit.SECONDS));
            var origin = harness.broker.connections().snapshot().get(0);
            origin.close();
            await(() -> harness.worker.registeredBrokerCount() == 1
                    && harness.broker.connections().snapshot().stream().anyMatch(connection -> connection != origin));
            harness.renewals.clear();
            assertNull(harness.renewals.poll(300, TimeUnit.MILLISECONDS), "Re-registration cannot revive old lease");
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertTrue(harness.finished.isEmpty());
        }
        try (Harness harness = new Harness(1, Duration.ofSeconds(1))) {
            harness.reply = renewal -> CompletableFuture.completedFuture(new LeaseRenewAck(renewal.getTaskId(),
                    renewal.getExecutionId(), renewal.getAttemptNo() + 1, renewal.getFencingToken(),
                    renewal.getRenewSeq(), ReportDisposition.APPLIED, Instant.now().plusSeconds(1), 1000L, null));
            harness.start.complete(null);
            harness.dispatch("wrong-ack", 150L);
            assertNotNull(harness.renewals.poll(3, TimeUnit.SECONDS));
            assertNull(harness.renewals.poll(200, TimeUnit.MILLISECONDS));
            assertEquals(1, harness.context.capacity().getActiveCount());
        }
    }

    @Test
    void correlatedAuthorityLossInterruptsOnlyTheRejectedAttempt() throws Exception {
        for (String code : List.of("STALE_ATTEMPT", "LEASE_EXPIRED")) {
            try (Harness harness = new Harness(2, Duration.ofSeconds(1))) {
                harness.reply = renewal -> {
                    if (renewal.getTaskId().equals("lost")) {
                        return CompletableFuture.completedFuture(new LeaseRenewAck(renewal.getTaskId(),
                                renewal.getExecutionId(), renewal.getAttemptNo(), renewal.getFencingToken(),
                                renewal.getRenewSeq(), ReportDisposition.REJECTED, null, null, null, code));
                    }
                    return CompletableFuture.completedFuture(Harness.ack(renewal, ReportDisposition.APPLIED));
                };
                harness.start.complete(null);
                assertTrue(harness.dispatch("lost", 150L).isAccepted());
                assertTrue(harness.dispatch("valid", 150L).isAccepted());
                await(() -> harness.renewals.stream().anyMatch(renew -> renew.getTaskId().equals("lost")));
                await(() -> harness.context.capacity().getActiveCount() == 1);
                assertTrue(harness.finished.isEmpty());
                harness.exit.countDown();
                assertEquals(MessageType.TASK_SUCCESS, harness.finished.poll(3, TimeUnit.SECONDS));
                assertNull(harness.finished.poll(150, TimeUnit.MILLISECONDS));
            }
        }
    }

    @Test
    void mismatchedAuthorityLossDoesNotInterruptHandler() throws Exception {
        try (Harness harness = new Harness(1, Duration.ofSeconds(1))) {
            harness.reply = renewal -> CompletableFuture.completedFuture(new LeaseRenewAck(renewal.getTaskId(),
                    renewal.getExecutionId(), renewal.getAttemptNo() + 1, renewal.getFencingToken(),
                    renewal.getRenewSeq(), ReportDisposition.REJECTED, null, null, null, "STALE_ATTEMPT"));
            harness.start.complete(null);
            assertTrue(harness.dispatch("wrong-stale", 150L).isAccepted());
            assertNotNull(harness.renewals.poll(3, TimeUnit.SECONDS));
            assertNull(harness.renewals.poll(200, TimeUnit.MILLISECONDS));
            assertEquals(1, harness.context.capacity().getActiveCount());
        }
    }

    private static final class Harness implements AutoCloseable {
        private final CompletableFuture<Void> start = new CompletableFuture<>();
        private final CountDownLatch exit = new CountDownLatch(1);
        private final LinkedBlockingQueue<LeaseRenew> renewals = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<MessageType> finished = new LinkedBlockingQueue<>();
        private final AtomicReference<Heartbeat> heartbeat = new AtomicReference<>();
        private final WorkerContext context;
        private final RpcServer broker;
        private final WorkerRuntime worker;
        private volatile String terminalRejectionCode;
        private volatile Function<LeaseRenew, CompletionStage<LeaseRenewAck>> reply = renewal ->
                CompletableFuture.completedFuture(ack(renewal, ReportDisposition.APPLIED));

        private Harness(int concurrency, Duration requestTimeout) throws Exception {
            context = new WorkerContext(new ExecutorRegistry(Map.of("executor", task -> exit.await())), concurrency, 1);
            broker = new RpcServer(new InetSocketAddress("127.0.0.1", 0), (connection, request) -> {
                if (request.getType() == MessageType.REGISTER) {
                    return CompletableFuture.completedFuture(new RegisterAck(true, null, "app", "broker"));
                }
                if (request.getType() == MessageType.HEARTBEAT) {
                    heartbeat.set((Heartbeat) request.getPayload());
                    return CompletableFuture.completedFuture(new HeartbeatAck(true, null));
                }
                if (request.getType() == MessageType.LEASE_RENEW) {
                    LeaseRenew renewal = (LeaseRenew) request.getPayload();
                    renewals.add(renewal);
                    return reply.apply(renewal);
                }
                AttemptPayload identity = (AttemptPayload) request.getPayload();
                ReportAck ack = new ReportAck(identity.getTaskId(), identity.getExecutionId(),
                        identity.getAttemptNo(), "1", ReportDisposition.APPLIED, null);
                if (request.getType() == MessageType.TASK_STARTED) {
                    return start.thenApply(ignored -> ack);
                }
                finished.add(request.getType());
                if (terminalRejectionCode != null) {
                    return CompletableFuture.completedFuture(new ReportAck(identity.getTaskId(), identity.getExecutionId(), identity.getAttemptNo(),
                            identity.getFencingToken(), ReportDisposition.REJECTED, "Broker fenced", terminalRejectionCode));
                }
                return CompletableFuture.completedFuture(ack);
            });
            broker.start();
            worker = new WorkerRuntime("worker", "app", "localhost", 0, Map.of(), context,
                    List.of(broker.address()), Duration.ofMillis(30), Duration.ofMillis(30), requestTimeout,
                    3, Duration.ofMillis(10), 1.0 / 3.0);
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
        }

        private DispatchAck dispatch(String id, Long duration) throws Exception {
            DispatchTask task = new DispatchTask("job", id, identity(id), 1, "executor", null, 5000, "run",
                    duration == null ? null : "1", duration,
                    duration == null ? null : Instant.now().plusMillis(duration));
            return (DispatchAck) broker.connections().snapshot().get(0).request(MessageType.DISPATCH_TASK,
                    task, Duration.ofSeconds(1)).get(2, TimeUnit.SECONDS).getPayload();
        }

        private static String identity(String task) {
            return UUID.nameUUIDFromBytes(task.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
        }

        private static LeaseRenewAck ack(LeaseRenew request, ReportDisposition disposition) {
            boolean accepted = disposition != ReportDisposition.REJECTED;
            return new LeaseRenewAck(request.getTaskId(), request.getExecutionId(), request.getAttemptNo(),
                    request.getFencingToken(), request.getRenewSeq(), disposition,
                    accepted ? Instant.now().plusSeconds(1) : null, accepted ? 1000L : null, null);
        }

        @Override
        public void close() {
            exit.countDown();
            worker.close();
            broker.close();
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean());
    }
}
