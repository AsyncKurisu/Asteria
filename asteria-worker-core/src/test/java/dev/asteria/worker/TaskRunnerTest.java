package dev.asteria.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.protocol.payload.*;
import dev.asteria.remote.RpcClient;
import dev.asteria.remote.RpcServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class TaskRunnerTest {
    @Test
    void runningPoolRejectsFullQueueWithTypedProofAndDoesNotTrackRefusedAttempt() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(task -> calls.incrementAndGet())) {
            assertTrue(harness.dispatch("first").isAccepted());
            ProtocolMessage started = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(started);
            assertEquals(MessageType.TASK_STARTED, started.getType());
            assertTrue(harness.dispatch("queued").isAccepted());

            DispatchAck refusal = harness.dispatch("overflow", 2);
            assertFalse(refusal.isAccepted());
            assertEquals("overflow", refusal.getTaskId());
            assertEquals(Harness.executionId("overflow"), refusal.getExecutionId());
            assertEquals(2, refusal.getAttemptNo());
            assertEquals("1", refusal.getFencingToken());
            assertEquals(DispatchAck.RejectionCode.QUEUE_FULL_BEFORE_START, refusal.getRejectionCode());
            assertEquals(1, harness.context.capacityRejectionCount());
            assertEquals(1, harness.context.capacity().getActiveCount());
            assertEquals(1, harness.context.capacity().getQueuedCount());
            assertEquals(0, calls.get());
            assertEquals(CancelStatus.NOT_FOUND, harness.cancel("overflow").getStatus());
            assertTrue(harness.reports.isEmpty());
        }
    }

    @Test
    void closedPoolRejectsWithoutQueueFullProof() throws Exception {
        try (Harness harness = new Harness(task -> fail("closed pool must never execute"))) {
            harness.context.close();
            DispatchAck refusal = harness.dispatch("closed");
            assertFalse(refusal.isAccepted());
            assertNull(refusal.getRejectionCode());
            assertEquals(0, harness.context.capacityRejectionCount());
        }
    }

    @Test
    void duplicateDispatchCannotConfirmAdmissionWhileFirstSubmissionWillBeRefused() throws Exception {
        CountDownLatch submissionEntered = new CountDownLatch(1);
        CountDownLatch releaseSubmission = new CountDownLatch(1);
        AtomicInteger submissions = new AtomicInteger();
        AtomicReference<Thread> duplicateThread = new AtomicReference<>();
        try (Harness harness = new Harness(task -> fail("rejected task must never execute"));
             TaskRunner runner = new TaskRunner(harness.context, "worker", Duration.ofSeconds(2),
                     3, Duration.ofMillis(10))) {
            var poolField = WorkerContext.class.getDeclaredField("pool");
            poolField.setAccessible(true);
            var original = (java.util.concurrent.ThreadPoolExecutor) poolField.get(harness.context);
            var rejecting = new java.util.concurrent.ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                    new java.util.concurrent.ArrayBlockingQueue<>(1)) {
                @Override
                public void execute(Runnable work) {
                    if (submissions.incrementAndGet() == 1) {
                        submissionEntered.countDown();
                        try {
                            assertTrue(releaseSubmission.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(failure);
                        }
                    }
                    throw new java.util.concurrent.RejectedExecutionException("test refusal");
                }
            };
            poolField.set(harness.context, rejecting);
            original.shutdownNow();
            var connection = harness.broker.connections().snapshot().get(0);
            DispatchTask task = new DispatchTask("job", "duplicate", Harness.executionId("duplicate"), 1,
                    "executor", null, 1000, null, "1", 30000L, Instant.now().plusSeconds(30));
            var first = CompletableFuture.supplyAsync(() -> runner.dispatch(connection, task));
            try {
                assertTrue(submissionEntered.await(3, TimeUnit.SECONDS));
                var duplicate = CompletableFuture.supplyAsync(() -> {
                    duplicateThread.set(Thread.currentThread());
                    return runner.dispatch(connection, task);
                });
                await(() -> duplicate.isDone() || duplicateThread.get() != null
                        && duplicateThread.get().getState() == Thread.State.BLOCKED);
                releaseSubmission.countDown();
                assertFalse(first.get(3, TimeUnit.SECONDS).isAccepted());
                assertFalse(duplicate.get(3, TimeUnit.SECONDS).isAccepted());
                assertEquals(2, submissions.get());
                assertTrue(harness.reports.isEmpty());
            } finally {
                releaseSubmission.countDown();
            }
        }
    }

    @Test
    void latencySampleMeasuresOnlyTheHandlerUsingSeparateQueueAndRpcGates() throws Exception {
        AtomicLong now = new AtomicLong();
        WorkerExecutionMetrics metrics = new WorkerExecutionMetrics(now::get);
        CountDownLatch poolEntered = new CountDownLatch(1);
        CountDownLatch releasePool = new CountDownLatch(1);
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        var started = new CompletableFuture<AttemptPayload>();
        var completion = new CompletableFuture<AttemptPayload>();
        var startPermission = new CompletableFuture<Void>();
        var completePermission = new CompletableFuture<Void>();
        try (WorkerContext context = new WorkerContext(new ExecutorRegistry(Map.of("executor", task -> {
                 handlerEntered.countDown();
                 assertTrue(releaseHandler.await(5, TimeUnit.SECONDS));
             })), 1, 1);
             TaskRunner runner = new TaskRunner(context, "worker", Duration.ofSeconds(5), 3,
                     Duration.ofMillis(10), 1.0 / 3, metrics);
             RpcServer broker = new RpcServer(new InetSocketAddress("127.0.0.1", 0), (connection, request) -> {
                 AttemptPayload payload = (AttemptPayload) request.getPayload();
                 if (request.getType() == MessageType.TASK_STARTED) {
                     started.complete(payload);
                     return startPermission.thenApply(ignored ->
                             Harness.acknowledgement(request, ReportDisposition.APPLIED, null));
                 }
                 completion.complete(payload);
                 return completePermission.thenApply(ignored ->
                         Harness.acknowledgement(request, ReportDisposition.APPLIED, null));
             })) {
            broker.start();
            try (RpcClient worker = new RpcClient(broker.address(), (connection, request) ->
                    CompletableFuture.failedFuture(new IllegalStateException("Unexpected message")), Duration.ofMillis(25))) {
                worker.start();
                await(() -> worker.connection().isPresent());
                context.execute(() -> {
                    poolEntered.countDown();
                    try {
                        releasePool.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(poolEntered.await(5, TimeUnit.SECONDS));
                String taskId = "measured";
                assertTrue(runner.dispatch(worker.connection().orElseThrow(), new DispatchTask(
                        "job", taskId, Harness.executionId(taskId), 1, "executor", null, 10000, null,
                        "1", 30000L, Instant.now().plusSeconds(30))).isAccepted());
                assertEquals(1, context.capacity().getQueuedCount());
                now.set(Duration.ofMillis(200).toNanos());
                releasePool.countDown();
                assertEquals(taskId, started.get(5, TimeUnit.SECONDS).getTaskId());
                assertEquals(0, metrics.snapshot(1).path("sampleCount").intValue());
                now.set(Duration.ofMillis(600).toNanos());
                startPermission.complete(null);
                assertTrue(handlerEntered.await(5, TimeUnit.SECONDS));
                assertEquals(0, metrics.snapshot(2).path("sampleCount").intValue());
                now.set(Duration.ofMillis(613).toNanos());
                releaseHandler.countDown();
                assertInstanceOf(TaskSuccess.class, completion.get(5, TimeUnit.SECONDS));
                now.set(Duration.ofMillis(1000).toNanos());
                var measured = metrics.snapshot(3);
                assertEquals(1, measured.path("sampleCount").intValue());
                assertEquals(13.0, measured.path("ewmaLatencyMillis").doubleValue());
                completePermission.complete(null);
            } finally {
                releasePool.countDown();
                releaseHandler.countDown();
                startPermission.complete(null);
                completePermission.complete(null);
            }
        }
    }

    @Test
    void heartbeatSamplesOnlyCompletedBusinessAndCountsOneOutcomeDespiteReportRetries() throws Exception {
        CountDownLatch enter = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Harness harness = new Harness(context -> {
            if ("cancelled".equals(context.getTaskId())) {
                enter.countDown();
                release.await();
            } else if ("failed".equals(context.getTaskId())) {
                throw new IllegalStateException("business failure");
            } else if ("oversized".equals(context.getTaskId())) {
                context.setResult(JsonNodeFactory.instance.textNode("x".repeat(1024 * 1024)));
            }
        }, 2)) {
            await(() -> harness.metrics().path("sampleCount").asInt(-1) == 0);
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "1",
                    ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("cancelled").isAccepted());
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            assertTrue(enter.await(3, TimeUnit.SECONDS));
            assertTrue(harness.dispatch("queued").isAccepted());
            assertFalse(harness.dispatch("rejected").isAccepted());
            assertEquals(0, harness.metrics().path("sampleCount").asInt(-1));
            assertEquals(CancelStatus.ACCEPTED, harness.cancel("queued").getStatus());
            assertEquals(CancelStatus.ACCEPTED, harness.cancel("cancelled").getStatus());
            for (int i = 0; i < 2; i++) {
                assertEquals(MessageType.TASK_STOPPED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            }
            assertEquals(0, harness.metrics().path("sampleCount").asInt(-1));

            assertTrue(harness.dispatch("success").isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            for (int i = 0; i < 3; i++) {
                assertEquals(MessageType.TASK_SUCCESS, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            }
            await(() -> harness.metrics().path("sampleCount").asInt(-1) == 1);
            assertEquals(0, harness.metrics().path("failureCount").asInt(-1));

            for (String task : List.of("failed", "oversized")) {
                assertTrue(harness.dispatch(task).isAccepted());
                assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
                assertEquals(MessageType.TASK_FAILED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            }
            await(() -> harness.metrics().path("sampleCount").asInt(-1) == 3);
            JsonNode snapshot = harness.metrics();
            assertEquals(2, snapshot.path("failureCount").asInt(-1));
            assertTrue(snapshot.path("sequence").asLong() > 0);
            assertTrue(snapshot.path("ewmaLatencyMillis").isNumber());
        } finally {
            release.countDown();
        }
    }

    @Test
    void dispatchCarriesRunAssociationToBusinessOverNetty() throws Exception {
        try (Harness harness = new Harness(context -> {
            assertEquals("run-42", context.getRunId());
            assertEquals("task-with-run", context.getTaskId());
            assertEquals("job", context.getJobId());
            assertEquals(Harness.executionId("task-with-run"), context.getExecutionId());
            assertEquals(3, context.getAttemptNo());
            assertEquals("input", context.getParameters().path("value").asText());
        })) {
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "1",
                    ReportDisposition.APPLIED, null));
            DispatchTask task = new DispatchTask("job", "task-with-run",
                    Harness.executionId("task-with-run"), 3, "executor",
                    JsonNodeFactory.instance.objectNode().put("value", "input"), 1000, "run-42", "1", 30000L, java.time.Instant.now().plusSeconds(30));
            DispatchAck ack = (DispatchAck) harness.broker.connections().snapshot().get(0)
                    .request(MessageType.DISPATCH_TASK, task, Duration.ofSeconds(2))
                    .get(3, TimeUnit.SECONDS).getPayload();
            assertTrue(ack.isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            ProtocolMessage completion = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(completion);
            assertEquals(MessageType.TASK_SUCCESS, completion.getType());
        }
    }

    @Test
    void oversizedResultReportsExplicitFailure() throws Exception {
        try (Harness harness = new Harness(context -> context.setResult(
                JsonNodeFactory.instance.textNode("x".repeat(1024 * 1024))))) {
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("large").isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            ProtocolMessage report = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(report);
            assertEquals(MessageType.TASK_FAILED, report.getType());
            assertTrue(((TaskFailed) report.getPayload()).getErrorMessage().contains("result"));
        }
    }
    @Test
    void waitsForStartPermissionAndReportsExecutorResult() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> {
            calls.incrementAndGet();
            assertEquals(Harness.executionId("t"), context.getExecutionId());
            assertEquals(1, context.getAttemptNo());
            assertNull(context.getRunId());
            assertEquals("input", context.getParameters().get("value").asText());
            context.setResult(JsonNodeFactory.instance.objectNode().put("answer", 42));
        })) {
            assertTrue(harness.dispatch("t").isAccepted());
            ProtocolMessage started = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(started);
            assertEquals(MessageType.TASK_STARTED, started.getType());
            assertEquals(0, calls.get());
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
            ProtocolMessage success = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(success);
            assertEquals(MessageType.TASK_SUCCESS, success.getType());
            assertEquals(42, ((TaskSuccess) success.getPayload()).getResult().get("answer").asInt());
            assertEquals(1, calls.get());
            await(() -> harness.broker.connections().snapshot().get(0).pendingCount() == 0
                    && harness.context.capacity().getActiveCount() == 0);
        }
    }

    @Test
    void startRejectionNeverInvokesBusiness() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> calls.incrementAndGet())) {
            assertTrue(harness.dispatch("t").isAccepted());
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.REJECTED, "stale task"));
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertEquals(0, calls.get());
            assertTrue(harness.reports.isEmpty());
        }
    }

    @Test
    void reportsRealExceptionAfterBusinessExits() throws Exception {
        try (Harness harness = new Harness(context -> { throw new IllegalStateException("business failed"); })) {
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("t").isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            TaskFailed failure = (TaskFailed) harness.reports.poll(3, TimeUnit.SECONDS).getPayload();
            assertEquals("business failed", failure.getErrorMessage());
            assertTrue(failure.getErrorStackTrace().contains("IllegalStateException"));
            assertTrue(failure.isExecutionStopped());
            await(() -> harness.context.capacity().getActiveCount() == 0);
        }
    }

    @Test
    void rejectsFullQueueBeforeInvokingThirdTask() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (Harness harness = new Harness(context -> release.await())) {
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("first").isAccepted());
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            assertTrue(harness.dispatch("second").isAccepted());
            assertFalse(harness.dispatch("third").isAccepted());
            release.countDown();
            assertEquals(MessageType.TASK_SUCCESS, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            assertEquals(MessageType.TASK_SUCCESS, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            await(() -> harness.context.capacity().getActiveCount() == 0);
        } finally {
            release.countDown();
        }
    }

    @Test
    void rejectsDispatchWhileConnectionRegistrationIsPending() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CompletableFuture<RegisterAck> registration = new CompletableFuture<>();
        try (Harness harness = new Harness(context -> calls.incrementAndGet(), registration)) {
            assertFalse(harness.dispatch("t").isAccepted());
            assertEquals(0, calls.get());
            assertTrue(harness.reports.isEmpty());
        }
    }

    @Test
    void queuedTaskCanBeRemovedAndReportsStoppedWithoutInvokingExecutor() throws Exception {
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        CountDownLatch blockerStarted = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> calls.incrementAndGet())) {
            harness.context.execute(() -> {
                blockerStarted.countDown();
                try {
                    releaseBlocker.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blockerStarted.await(3, TimeUnit.SECONDS));
            assertTrue(harness.dispatch("queued").isAccepted());

            CancelResult cancelled = harness.cancel("queued");

            assertEquals(CancelStatus.ACCEPTED, cancelled.getStatus());
            ProtocolMessage stopped = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(stopped);
            assertEquals(MessageType.TASK_STOPPED, stopped.getType());
            assertEquals(0, calls.get());
        } finally {
            releaseBlocker.countDown();
        }
    }

    @Test
    void runningCancellationInterruptsAndReportsStoppedOnlyAfterExecutorReturns() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        try (Harness harness = new Harness(context -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException expected) {
                returned.countDown();
            }
        })) {
            assertTrue(harness.dispatch("running").isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
            assertTrue(entered.await(3, TimeUnit.SECONDS));

            assertEquals(CancelStatus.ACCEPTED, harness.cancel("running").getStatus());

            assertTrue(returned.await(3, TimeUnit.SECONDS));
            ProtocolMessage stopped = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(stopped);
            assertEquals(MessageType.TASK_STOPPED, stopped.getType());
        }
    }

    @Test
    void ignoredInterruptDoesNotReportStoppedUntilBusinessReturns() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Harness harness = new Harness(context -> {
            entered.countDown();
            while (release.getCount() > 0) {
                try {
                    release.await();
                } catch (InterruptedException ignored) {
                    // Simulate business code that does not stop on interrupt.
                }
            }
        })) {
            assertTrue(harness.dispatch("ignores-interrupt").isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(CancelStatus.ACCEPTED, harness.cancel("ignores-interrupt").getStatus());
            assertNull(harness.reports.poll(150, TimeUnit.MILLISECONDS));

            release.countDown();

            ProtocolMessage stopped = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(stopped);
            assertEquals(MessageType.TASK_STOPPED, stopped.getType());
        }
    }

    @Test
    void completionReportUsesConfiguredFiniteRetries() throws Exception {
        try (Harness harness = new Harness(context -> {}, 2)) {
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("report-retry").isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            int attempts = 0;
            while (System.nanoTime() < deadline && attempts < 3) {
                ProtocolMessage report = harness.reports.poll(200, TimeUnit.MILLISECONDS);
                if (report != null && report.getType() == MessageType.TASK_SUCCESS) {
                    attempts++;
                }
            }
            assertEquals(3, attempts);
        }
    }

    @Test
    void duplicateStartedAcknowledgementNeverAuthorizesBusiness() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> calls.incrementAndGet())) {
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1",
                    ReportDisposition.DUPLICATE, null));
            harness.dispatch("t");
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertEquals(0, calls.get());
        }
    }

    @Test
    void mismatchedStartedAcknowledgementNeverAuthorizesBusiness() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> calls.incrementAndGet())) {
            harness.echoStartIdentity = false;
            harness.startAck.complete(new ReportAck("other", "550e8400-e29b-41d4-a716-446655440000", 1, "1",
                    ReportDisposition.APPLIED, null));
            harness.dispatch("t");
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertEquals(0, calls.get());
        }
    }

    @Test
    void oldCancelCannotInterruptNewAttemptOfSameTask() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger interrupted = new AtomicInteger();
        try (Harness harness = new Harness(context -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException failure) {
                interrupted.incrementAndGet();
            }
        })) {
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 2, "1",
                    ReportDisposition.APPLIED, null));
            harness.dispatch("t", 2);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(CancelStatus.NOT_FOUND, harness.cancel("t").getStatus());
            assertEquals(0, interrupted.get());
            release.countDown();
        } finally {
            release.countDown();
        }
    }

    @Test
    void duplicateActiveDispatchDoesNotQueueSecondInvocation() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        try (Harness harness = new Harness(context -> {
            calls.incrementAndGet();
            release.await();
        })) {
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1",
                    ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("t").isAccepted());
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            assertTrue(harness.dispatch("t").isAccepted());
            assertEquals(0, harness.context.capacity().getQueuedCount());
            release.countDown();
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertEquals(1, calls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void completionRetriesIgnoreMismatchedAckAndKeepOriginalIdentity() throws Exception {
        try (Harness harness = new Harness(context -> {})) {
            harness.mismatchedReportAcks.set(2);
            harness.startAck.complete(new ReportAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1",
                    ReportDisposition.APPLIED, null));
            harness.dispatch("report-identity", 3);
            ProtocolMessage started = harness.reports.poll(3, TimeUnit.SECONDS);
            assertNotNull(started);
            for (int retry = 0; retry < 3; retry++) {
                ProtocolMessage completion = harness.reports.poll(3, TimeUnit.SECONDS);
                assertNotNull(completion, "Completion must retry mismatched acknowledgement " + retry);
                assertEquals(MessageType.TASK_SUCCESS, completion.getType());
                AttemptPayload payload = (AttemptPayload) completion.getPayload();
                assertEquals("report-identity", payload.getTaskId());
                assertEquals(Harness.executionId("report-identity"), payload.getExecutionId());
                assertEquals(3, payload.getAttemptNo());
            }
            assertNull(harness.reports.poll(100, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void wrongTokenStartedAckDoesNotInvokeHandler() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> calls.incrementAndGet())) {
            harness.echoStartIdentity = false;
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "2",
                    ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("t").isAccepted());
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertEquals(0, calls.get());
        }
    }

    @Test
    void wrongTokenCancelDoesNotInterruptRunningHandler() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger interrupts = new AtomicInteger();
        try (Harness harness = new Harness(context -> {
            entered.countDown();
            try { release.await(); } catch (InterruptedException failure) { interrupts.incrementAndGet(); }
        })) {
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "1",
                    ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("t").isAccepted());
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            CancelResult result = (CancelResult) harness.broker.connections().snapshot().get(0).request(
                    MessageType.CANCEL_TASK, new CancelTask("job", "t", Harness.executionId("t"),
                            1, "2", CancelReason.TIMEOUT), Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS).getPayload();
            assertEquals(CancelStatus.NOT_FOUND, result.getStatus());
            assertEquals("2", result.getFencingToken());
            assertEquals(0, interrupts.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void wrongTokenDuplicateAndQueuedCancelLeaveOriginalWorkIntact() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> {
            calls.incrementAndGet();
            entered.countDown();
            release.await();
        })) {
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "1",
                    ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("running").isAccepted());
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(harness.dispatch("queued").isAccepted());
            var connection = harness.broker.connections().snapshot().get(0);
            DispatchAck duplicate = (DispatchAck) connection.request(MessageType.DISPATCH_TASK,
                    new DispatchTask("job", "queued", Harness.executionId("queued"), 1, "executor", null,
                            1000, null, "2", 30000L, java.time.Instant.now().plusSeconds(30)),
                    Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS).getPayload();
            assertFalse(duplicate.isAccepted());
            assertEquals("2", duplicate.getFencingToken());
            CancelResult cancel = (CancelResult) connection.request(MessageType.CANCEL_TASK,
                    new CancelTask("job", "queued", Harness.executionId("queued"), 1, "2", CancelReason.TIMEOUT),
                    Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS).getPayload();
            assertEquals(CancelStatus.NOT_FOUND, cancel.getStatus());
            assertEquals(1, harness.context.capacity().getQueuedCount());
            release.countDown();
            await(() -> calls.get() == 2);
        } finally {
            release.countDown();
        }
    }

    @Test
    void otherBrokerConnectionCannotReplayOrCancelActiveAttempt() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        WorkerContext context = new WorkerContext(new ExecutorRegistry(Map.of("executor", task -> {
            calls.incrementAndGet();
            entered.countDown();
            release.await();
        })), 1, 1);
        dev.asteria.remote.RpcHandler handler = (connection, request) -> {
            if (request.getType() == MessageType.REGISTER) {
                return CompletableFuture.completedFuture(new RegisterAck(true, null, "app", "broker"));
            }
            if (request.getType() == MessageType.HEARTBEAT) {
                return CompletableFuture.completedFuture(new HeartbeatAck(true, null));
            }
            return CompletableFuture.completedFuture(Harness.acknowledgement(request, ReportDisposition.APPLIED, null));
        };
        try (RpcServer first = new RpcServer(new InetSocketAddress("127.0.0.1", 0), handler);
             RpcServer second = new RpcServer(new InetSocketAddress("127.0.0.1", 0), handler)) {
            first.start();
            second.start();
            try (WorkerRuntime worker = new WorkerRuntime("worker", "app", "localhost", 0, Map.of(), context,
                    List.of(first.address(), second.address()), Duration.ofMillis(30), Duration.ofMillis(30),
                    Duration.ofSeconds(2), 3, Duration.ofMillis(10))) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 2);
                DispatchTask task = new DispatchTask("job", "t", Harness.executionId("t"), 1, "executor", null,
                        1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30));
                var origin = first.connections().snapshot().get(0);
                var other = second.connections().snapshot().get(0);
                assertTrue(((DispatchAck) origin.request(MessageType.DISPATCH_TASK, task, Duration.ofSeconds(2))
                        .get(3, TimeUnit.SECONDS).getPayload()).isAccepted());
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertFalse(((DispatchAck) other.request(MessageType.DISPATCH_TASK, task, Duration.ofSeconds(2))
                        .get(3, TimeUnit.SECONDS).getPayload()).isAccepted());
                assertEquals(CancelStatus.NOT_FOUND, ((CancelResult) other.request(MessageType.CANCEL_TASK,
                        new CancelTask("job", "t", Harness.executionId("t"), 1, "1", CancelReason.TIMEOUT),
                        Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS).getPayload()).getStatus());
                assertEquals(1, calls.get());
                release.countDown();
            }
        } finally {
            release.countDown();
            context.close();
        }
    }

    @Test
    void definitiveStaleCompletionAcknowledgementStopsRetries() throws Exception {
        try (Harness harness = new Harness(context -> {})) {
            harness.staleReportAck = true;
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "1",
                    ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("t").isAccepted());
            assertEquals(MessageType.TASK_STARTED, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            assertEquals(MessageType.TASK_SUCCESS, harness.reports.poll(3, TimeUnit.SECONDS).getType());
            assertNull(harness.reports.poll(300, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void closedOriginInterruptsRunningAndRemovesQueuedWithoutReports() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> {
            calls.incrementAndGet();
            entered.countDown();
            while (release.getCount() > 0) {
                try {
                    release.await();
                } catch (InterruptedException expected) {
                    interrupted.countDown();
                }
            }
        })) {
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "1",
                    ReportDisposition.APPLIED, null));
            assertTrue(harness.dispatch("running").isAccepted());
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(harness.dispatch("queued").isAccepted());
            harness.broker.connections().snapshot().get(0).close();
            assertTrue(interrupted.await(3, TimeUnit.SECONDS));
            await(() -> harness.context.capacity().getQueuedCount() == 0);
            assertEquals(1, harness.context.capacity().getActiveCount());
            release.countDown();
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertEquals(1, calls.get());
            assertEquals(1, harness.reports.size());
        } finally {
            release.countDown();
        }
    }

    @Test
    void lateStartAcknowledgementAfterCloseDoesNotInvokeHandler() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> calls.incrementAndGet())) {
            assertTrue(harness.dispatch("t").isAccepted());
            assertNotNull(harness.reports.poll(3, TimeUnit.SECONDS));
            harness.broker.connections().snapshot().get(0).close();
            harness.startAck.complete(new ReportAck("t", Harness.executionId("t"), 1, "1",
                    ReportDisposition.APPLIED, null));
            await(() -> harness.context.capacity().getActiveCount() == 0);
            assertEquals(0, calls.get());
            assertTrue(harness.reports.isEmpty());
        }
    }

    @Test
    void abandonmentBeforeEnqueueRemovesTaskAfterSubmission() throws Exception {
        CountDownLatch blockerEntered = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        CountDownLatch submissionEntered = new CountDownLatch(1);
        CountDownLatch releaseSubmission = new CountDownLatch(1);
        AtomicInteger submissions = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        try (Harness harness = new Harness(context -> calls.incrementAndGet());
             TaskRunner runner = new TaskRunner(harness.context, "worker", Duration.ofSeconds(2),
                     3, Duration.ofMillis(10))) {
            var poolField = WorkerContext.class.getDeclaredField("pool");
            poolField.setAccessible(true);
            var oldPool = (java.util.concurrent.ThreadPoolExecutor) poolField.get(harness.context);
            var pool = new java.util.concurrent.ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                    new java.util.concurrent.ArrayBlockingQueue<>(1)) {
                @Override
                public void execute(Runnable work) {
                    if (submissions.incrementAndGet() == 2) {
                        submissionEntered.countDown();
                        try {
                            if (!releaseSubmission.await(3, TimeUnit.SECONDS)) {
                                throw new AssertionError("Timed out waiting to enqueue");
                            }
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(failure);
                        }
                    }
                    super.execute(work);
                }
            };
            poolField.set(harness.context, pool);
            oldPool.shutdownNow();
            harness.context.execute(() -> {
                blockerEntered.countDown();
                try {
                    releaseBlocker.await();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blockerEntered.await(3, TimeUnit.SECONDS));
            var connection = harness.broker.connections().snapshot().get(0);
            DispatchTask task = new DispatchTask("job", "race", Harness.executionId("race"), 1,
                    "executor", null, 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30));
            var dispatch = CompletableFuture.supplyAsync(() -> runner.dispatch(connection, task));
            assertTrue(submissionEntered.await(3, TimeUnit.SECONDS));
            connection.close();
            runner.abandonConnection(connection);
            releaseSubmission.countDown();
            assertTrue(dispatch.get(3, TimeUnit.SECONDS).isAccepted());
            assertEquals(0, harness.context.capacity().getQueuedCount());
            assertEquals(1, harness.context.capacity().getActiveCount());
            assertEquals(0, calls.get());
            assertTrue(harness.reports.isEmpty());
        } finally {
            releaseSubmission.countDown();
            releaseBlocker.countDown();
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean());
    }

    private static final class Harness implements AutoCloseable {
        private final LinkedBlockingQueue<ProtocolMessage> reports = new LinkedBlockingQueue<>();
        private final AtomicReference<Heartbeat> heartbeat = new AtomicReference<>();
        private final CompletableFuture<ReportAck> startAck = new CompletableFuture<>();
        private boolean echoStartIdentity = true;
        private volatile boolean staleReportAck;
        private final AtomicInteger mismatchedReportAcks = new AtomicInteger();
        private final WorkerContext context;
        private final RpcServer broker;
        private final WorkerRuntime worker;

        private Harness(TaskExecutor executor) throws Exception {
            this(executor, 0);
        }

        private Harness(TaskExecutor executor, int failedReports) throws Exception {
            this(executor, CompletableFuture.completedFuture(new RegisterAck(true, null, "app", "broker")),
                    failedReports);
            await(() -> worker.registeredBrokerCount() == 1);
        }

        private Harness(TaskExecutor executor, CompletableFuture<RegisterAck> registration) throws Exception {
            this(executor, registration, 0);
        }

        private Harness(TaskExecutor executor, CompletableFuture<RegisterAck> registration, int failedReports) throws Exception {
            context = new WorkerContext(new ExecutorRegistry(Map.of("executor", executor)), 1, 1);
            AtomicInteger failedReportCount = new AtomicInteger(failedReports);
            broker = new RpcServer(new InetSocketAddress("127.0.0.1", 0), (connection, request) -> {
                if (request.getType() == MessageType.REGISTER) {
                    return registration;
                }
                if (request.getType() == MessageType.HEARTBEAT) {
                    heartbeat.set((Heartbeat) request.getPayload());
                    return CompletableFuture.completedFuture(new HeartbeatAck(true, null));
                }
                reports.add(request);
                if (request.getType() == MessageType.TASK_STARTED) {
                    return startAck.thenApply(ack -> echoStartIdentity ? acknowledgement(request,
                            ack.getDisposition(), ack.getMessage()) : ack);
                }
                if (request.getType() == MessageType.TASK_SUCCESS && staleReportAck) {
                    AttemptPayload payload = (AttemptPayload) request.getPayload();
                    return CompletableFuture.completedFuture(new ReportAck(payload.getTaskId(), payload.getExecutionId(),
                            payload.getAttemptNo(), payload.getFencingToken(), ReportDisposition.REJECTED, null,
                            "STALE_ATTEMPT"));
                }
                if (request.getType() == MessageType.TASK_SUCCESS && failedReportCount.getAndUpdate(value ->
                        value > 0 ? value - 1 : value) > 0) {
                    return CompletableFuture.completedFuture(acknowledgement(request, ReportDisposition.REJECTED, "temporary report failure"));
                }
                if (mismatchedReportAcks.getAndUpdate(value -> value > 0 ? value - 1 : value) > 0) {
                    AttemptPayload attempt = (AttemptPayload) request.getPayload();
                    return CompletableFuture.completedFuture(new ReportAck(attempt.getTaskId(),
                            attempt.getExecutionId(), attempt.getAttemptNo() + 1, "1", ReportDisposition.APPLIED, null));
                }
                return CompletableFuture.completedFuture(acknowledgement(request, ReportDisposition.DUPLICATE, null));
            });
            broker.start();
            worker = new WorkerRuntime("worker", "app", "localhost", 0, Map.of(), context,
                    List.of(broker.address()), Duration.ofMillis(30), Duration.ofMillis(30), Duration.ofSeconds(2),
                    3, Duration.ofMillis(10));
            worker.start();
            await(() -> broker.connections().size() == 1);
        }

        private JsonNode metrics() {
            return Json.tree(heartbeat.get()).path("metrics");
        }

        private static String executionId(String taskId) {
            return java.util.UUID.nameUUIDFromBytes(taskId.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
        }

        private static ReportAck acknowledgement(ProtocolMessage request, ReportDisposition disposition, String message) {
            AttemptPayload payload = (AttemptPayload) request.getPayload();
            return new ReportAck(payload.getTaskId(), payload.getExecutionId(), payload.getAttemptNo(), "1", disposition, message);
        }

        private DispatchAck dispatch(String taskId) throws Exception {
            return dispatch(taskId, 1);
        }

        private DispatchAck dispatch(String taskId, int attemptNo) throws Exception {
            return (DispatchAck) broker.connections().snapshot().get(0).request(MessageType.DISPATCH_TASK,
                    new DispatchTask("job", taskId, executionId(taskId), attemptNo, "executor",
                            JsonNodeFactory.instance.objectNode().put("value", "input"), 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30)), Duration.ofSeconds(2))
                    .get(3, TimeUnit.SECONDS).getPayload();
        }

        private CancelResult cancel(String taskId) throws Exception {
            return (CancelResult) broker.connections().snapshot().get(0).request(MessageType.CANCEL_TASK,
                    new CancelTask("job", taskId, executionId(taskId), 1, "1", CancelReason.TIMEOUT), Duration.ofSeconds(2))
                    .get(3, TimeUnit.SECONDS).getPayload();
        }

        @Override
        public void close() {
            worker.close();
            broker.close();
        }
    }
}
