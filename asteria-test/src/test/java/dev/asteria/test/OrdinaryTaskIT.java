package dev.asteria.test;

import dev.asteria.broker.task.TaskService;
import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.trigger.TriggerService;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.*;
import dev.asteria.remote.RpcClient;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.*;
import dev.asteria.worker.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class OrdinaryTaskIT {
    @Test
    void heartbeatOfflineOnlyFiltersNewWorkWhileCurrentLeaseAndReportsRemainValid() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2), Duration.ofSeconds(1), true,
                Duration.ofSeconds(1), Duration.ofSeconds(3))) {
            String trigger = fixture.trigger("{}");
            try (FrameFaultProxy proxy = new FrameFaultProxy(fixture.server.address().getPort());
                 WorkerRuntime worker = fixture.worker(context -> {
                entered.countDown();
                if (!release.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Heartbeat separation test gate exceeded");
                }
                context.setResult(parse("{\"ok\":true}"));
            }, new InetSocketAddress("127.0.0.1", proxy.getPort()))) {
                worker.start();
                await(fixture::hasFreshCapacity);
                proxy.setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT);
                RunData run = fixture.triggers.fire(trigger);
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                String taskId = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getId();
                TaskAttempt original = fixture.attempts.find(taskId, 1).orElseThrow();
                await(() -> fixture.registry.onlineWorkers().isEmpty()
                        && fixture.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class)
                        >= original.getLeaseExpireAt().toEpochMilli()
                        && fixture.attempts.find(taskId, 1).orElseThrow().getLeaseRenewSeq() >= 3);
                assertEquals("RUNNING", fixture.store.getRun(run.getId()).getStatus());
                assertEquals(AttemptStatus.RUNNING, fixture.attempts.find(taskId, 1).orElseThrow().getStatus());
                assertEquals(1, fixture.attempts.listByTask(taskId).size());
                RunData noCandidate = fixture.triggers.fire(trigger);
                await(() -> "FAILED".equals(fixture.store.getRun(noCandidate.getId()).getStatus()));
                TaskData unassigned = fixture.store.getRun(noCandidate.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals(0, unassigned.getCurrentAttemptNo());
                assertTrue(fixture.attempts.listByTask(unassigned.getId()).isEmpty());
                release.countDown();
                await(() -> "SUCCESS".equals(fixture.store.getRun(run.getId()).getStatus()));
                proxy.setDropPredicate(frame -> false);
                await(() -> fixture.registry.onlineWorkers().size() == 1);
                assertEquals(1, worker.registeredBrokerCount());
                RunData restored = fixture.triggers.fire(trigger);
                await(() -> "SUCCESS".equals(fixture.store.getRun(restored.getId()).getStatus()));
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    void timeoutCancelUsesBoundConnectionEvenWhenHeartbeatHasExpired() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch exited = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2), Duration.ofSeconds(1), true,
                Duration.ofSeconds(1), Duration.ofSeconds(3))) {
            String trigger = fixture.triggerWithPolicy(2, 10, 1800);
            try (FrameFaultProxy proxy = new FrameFaultProxy(fixture.server.address().getPort());
                 WorkerRuntime worker = fixture.worker(context -> {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } finally {
                    exited.countDown();
                }
            }, new InetSocketAddress("127.0.0.1", proxy.getPort()))) {
                worker.start();
                await(fixture::hasFreshCapacity);
                proxy.setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT);
                RunData run = fixture.triggers.fire(trigger);
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                await(() -> fixture.registry.onlineWorkers().isEmpty());
                assertTrue(exited.await(4, TimeUnit.SECONDS), "An offline node with a bound connection must receive Cancel");
                await(() -> "FAILED".equals(fixture.store.getRun(run.getId()).getStatus()));
                TaskData task = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals("DEAD", task.getStatus());
                assertEquals(0, task.getRetryCount(), "Total Task timeout never resets the automatic retry window");
                assertEquals(1, task.getCurrentAttemptNo());
                assertEquals(AttemptStatus.TIMED_OUT, fixture.attempts.find(task.getId(), 1).orElseThrow().getStatus());
            }
        }
    }

    @Test
    void currentAttemptWrongTokenIsRejectedOverRegisteredTcpBeforeAnyAggregation() throws Exception {
        try (Fixture fixture = new Fixture()) {
            CompletableFuture<DispatchTask> delivery = new CompletableFuture<>();
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                DispatchTask task = (DispatchTask) message.getPayload();
                delivery.complete(task);
                return CompletableFuture.completedFuture(dispatchAck(task, true, null));
            }, Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                RunData run = fixture.triggers.fire(fixture.trigger("{}"));
                DispatchTask task = delivery.get(5, TimeUnit.SECONDS);
                await(() -> fixture.tasks.pendingDispatches() == 0);
                String wrongToken = Long.toString(Long.parseLong(task.getFencingToken()) + 1);
                String before = Json.write(fixture.store.getRun(run.getId()));
                String history = Json.write(fixture.attempts.listByTask(task.getTaskId()));
                ReportAck rejectedStart = report(worker, MessageType.TASK_STARTED,
                        new TaskStarted(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(),
                                wrongToken, fixture.workerId, Instant.now()));
                assertEquals("STALE_ATTEMPT", rejectedStart.getRejectionCode());
                assertEquals(wrongToken, rejectedStart.getFencingToken(), "Reject ACK echoes request, not stored authority");
                assertEquals(before, Json.write(fixture.store.getRun(run.getId())));
                assertEquals(history, Json.write(fixture.attempts.listByTask(task.getTaskId())));
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_STARTED,
                        new TaskStarted(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(),
                                task.getFencingToken(), fixture.workerId, Instant.now())).getDisposition());
                before = Json.write(fixture.store.getRun(run.getId()));
                history = Json.write(fixture.attempts.listByTask(task.getTaskId()));
                Payload[] stale = {
                        new TaskSuccess(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(),
                                wrongToken, fixture.workerId, Instant.now(), Json.tree("late")),
                        new TaskFailed(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(),
                                wrongToken, fixture.workerId, Instant.now(), "late failure", null, true),
                        new TaskStopped(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(),
                                wrongToken, fixture.workerId, Instant.now(), CancelReason.TIMEOUT)
                };
                MessageType[] types = {MessageType.TASK_SUCCESS, MessageType.TASK_FAILED, MessageType.TASK_STOPPED};
                for (int index = 0; index < stale.length; index++) {
                    ReportAck response = report(worker, types[index], stale[index]);
                    assertEquals(ReportDisposition.REJECTED, response.getDisposition());
                    assertEquals("STALE_ATTEMPT", response.getRejectionCode());
                    assertEquals(before, Json.write(fixture.store.getRun(run.getId())));
                    assertEquals(history, Json.write(fixture.attempts.listByTask(task.getTaskId())));
                }
                var renewal = new LeaseRenew(task.getJobId(), task.getTaskId(), fixture.workerId,
                        task.getExecutionId(), task.getAttemptNo(), wrongToken, 1);
                LeaseRenewAck renewAck = (LeaseRenewAck) worker.connection().orElseThrow()
                        .request(MessageType.LEASE_RENEW, renewal, Duration.ofSeconds(3)).get(4, TimeUnit.SECONDS).getPayload();
                assertEquals("STALE_ATTEMPT", renewAck.getRejectionCode());
                assertNull(renewAck.getLeaseExpireAt());
                assertEquals(before, Json.write(fixture.store.getRun(run.getId())));
                assertEquals(history, Json.write(fixture.attempts.listByTask(task.getTaskId())));
                TaskSuccess success = new TaskSuccess(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(),
                        task.getFencingToken(), fixture.workerId, Instant.now(), Json.tree(42));
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_SUCCESS, success).getDisposition());
                String terminal = Json.write(fixture.store.getRun(run.getId()));
                assertEquals(ReportDisposition.DUPLICATE, report(worker, MessageType.TASK_SUCCESS, success).getDisposition());
                assertEquals(terminal, Json.write(fixture.store.getRun(run.getId())));
            }
        }
    }

    private static com.fasterxml.jackson.databind.JsonNode parse(String json) {
        return Json.read(json, com.fasterxml.jackson.databind.JsonNode.class);
    }

    @Test
    void missingTaskReportsReturnRejectionWithoutChangingAnExistingRun() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(5), Duration.ofSeconds(30), false)) {
            String trigger = fixture.trigger("{}");
            RunData run = fixture.store.createRun(trigger, Instant.now(), fixture.tasks::broadcastTargets);
            String before = Json.write(fixture.store.getRun(run.getId()));
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) ->
                    CompletableFuture.completedFuture(dispatchAck((DispatchTask) message.getPayload(), true, null)), Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                String missing = UUID.randomUUID().toString();
                String missingExecution = UUID.randomUUID().toString();
                String job = run.getJobs().get(0).getId();
                Payload[] reports = {
                        new TaskStarted(job, missing, missingExecution, 1, "1", fixture.workerId, Instant.now()),
                        new TaskSuccess(job, missing, missingExecution, 1, "1", fixture.workerId, Instant.now(), parse("42"))
                };
                MessageType[] types = {MessageType.TASK_STARTED, MessageType.TASK_SUCCESS};
                for (int index = 0; index < reports.length; index++) {
                    ReportAck ack = (ReportAck) worker.connection().orElseThrow()
                            .request(types[index], reports[index], Duration.ofSeconds(3))
                            .get(4, TimeUnit.SECONDS).getPayload();
                    assertFalse(ack.isAccepted());
                    assertEquals("Task not found", ack.getMessage());
                    assertEquals(before, Json.write(fixture.store.getRun(run.getId())));
                    assertTrue(fixture.tasks.activity().isIdle(run.getBucketId()));
                }
            }
        }
    }

    @Test
    void dispatchAckBeforeStartedAndUnconfirmedFailureCannotCompleteRun() throws Exception {
        try (Fixture fixture = new Fixture()) {
            CompletableFuture<DispatchTask> received = new CompletableFuture<>();
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                received.complete((DispatchTask) message.getPayload());
                return CompletableFuture.completedFuture(dispatchAck((DispatchTask) message.getPayload(), true, null));
            }, Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                RunData run = fixture.triggers.fire(fixture.trigger("{}"));
                DispatchTask task = received.get(5, TimeUnit.SECONDS);
                await(() -> fixture.tasks.pendingDispatches() == 0);
                assertHierarchyStatus(fixture.store.getRun(run.getId()), "DISPATCHED");
                var connection = worker.connection().orElseThrow();
                ReportAck unconfirmed = (ReportAck) connection.request(MessageType.TASK_FAILED,
                        new TaskFailed(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), fixture.workerId, Instant.now(),
                                "still executing", null, false), Duration.ofSeconds(3))
                        .get(4, TimeUnit.SECONDS).getPayload();
                assertFalse(unconfirmed.isAccepted());
                assertHierarchyStatus(fixture.store.getRun(run.getId()), "DISPATCHED");
                ReportAck started = (ReportAck) connection.request(MessageType.TASK_STARTED,
                        new TaskStarted(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), fixture.workerId, Instant.now()),
                        Duration.ofSeconds(3)).get(4, TimeUnit.SECONDS).getPayload();
                assertTrue(started.isAccepted());
                assertHierarchyStatus(fixture.store.getRun(run.getId()), "RUNNING");
                ReportAck finished = (ReportAck) connection.request(MessageType.TASK_SUCCESS,
                        new TaskSuccess(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), fixture.workerId, Instant.now(), parse("42")),
                        Duration.ofSeconds(3)).get(4, TimeUnit.SECONDS).getPayload();
                assertTrue(finished.isAccepted());
                assertHierarchyStatus(fixture.store.getRun(run.getId()), "SUCCESS");
            }
        }
    }

    @Test
    void confirmedStartSurvivesMissingDispatchAck() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofMillis(500))) {
            CompletableFuture<DispatchTask> startedTask = new CompletableFuture<>();
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                DispatchTask task = (DispatchTask) message.getPayload();
                return connection.request(MessageType.TASK_STARTED,
                        new TaskStarted(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), fixture.workerId, Instant.now()),
                        Duration.ofSeconds(3)).thenCompose(reply -> {
                            if (((ReportAck) reply.getPayload()).isAccepted()) {
                                startedTask.complete(task);
                            } else {
                                startedTask.completeExceptionally(new AssertionError("STARTED rejected"));
                            }
                            return new CompletableFuture<DispatchAck>();
                        });
            }, Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                RunData run = fixture.triggers.fire(fixture.trigger("{}"));
                DispatchTask task = startedTask.get(5, TimeUnit.SECONDS);
                await(() -> fixture.tasks.pendingDispatches() == 0);
                assertHierarchyStatus(fixture.store.getRun(run.getId()), "RUNNING");
                ReportAck finished = (ReportAck) worker.connection().orElseThrow().request(MessageType.TASK_SUCCESS,
                        new TaskSuccess(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), fixture.workerId, Instant.now(), parse("42")),
                        Duration.ofSeconds(3)).get(4, TimeUnit.SECONDS).getPayload();
                assertTrue(finished.isAccepted());
                assertHierarchyStatus(fixture.store.getRun(run.getId()), "SUCCESS");
            }
        }
    }

    @Test
    void realWorkerRejectsFullExecutionQueueDespiteStaleCapacitySnapshot() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch occupied = new CountDownLatch(1);
        try (Fixture fixture = new Fixture()) {
            String trigger = fixture.trigger("{}");
            WorkerContext context = new WorkerContext(new ExecutorRegistry(Map.of("execute",
                    task -> calls.incrementAndGet())), 1, 2);
            try (FrameFaultProxy proxy = new FrameFaultProxy(fixture.server.address().getPort());
                 WorkerRuntime worker = new WorkerRuntime(fixture.workerId, fixture.app, "localhost", 0, Map.of(),
                         context, List.of(new InetSocketAddress("127.0.0.1", proxy.getPort())), Duration.ofMillis(100),
                         Duration.ofMillis(50), Duration.ofSeconds(3))) {
                proxy.setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT
                        && (frame.getPayload().path("activeCount").asInt() > 0
                        || frame.getPayload().path("queuedCount").asInt() > 0));
                worker.start();
                await(fixture::hasFreshCapacity);
                context.execute(() -> {
                    occupied.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(occupied.await(3, TimeUnit.SECONDS));
                context.execute(() -> {});
                context.execute(() -> {});
                assertEquals(0, context.capacity().getAvailableQueueSlots());
                assertEquals(2, fixture.registry.onlineWorkers().get(0).getAvailableQueueSlots());
                RunData run = fixture.triggers.fire(trigger);
                await(() -> fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getDelayCount() > 0);
                TaskData delayed = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals(0, delayed.getRetryCount());
                assertEquals(1, delayed.getCurrentAttemptNo());
                TaskAttempt rejected = fixture.attempts.find(delayed.getId(), 1).orElseThrow();
                assertEquals(AttemptStatus.FAILED, rejected.getStatus());
                assertNull(rejected.getStartedTime());
                assertEquals("REJECTED_BEFORE_START", rejected.getErrorCode());
                assertTrue(rejected.getErrorMessage().contains("Worker execution queue"));
                assertEquals(0, calls.get());
                proxy.setDropPredicate(frame -> false);
                release.countDown();
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("SUCCESS"));
                RunData saved = fixture.store.getRun(run.getId());
                assertHierarchyStatus(saved, "SUCCESS");
                TaskData completed = saved.getJobs().get(0).getTasks().get(0);
                assertEquals(delayed.getExecutionId(), completed.getExecutionId());
                assertEquals(2, completed.getCurrentAttemptNo());
                assertEquals(0, completed.getRetryCount());
                assertEquals(AttemptStatus.SUCCESS, fixture.attempts.find(completed.getId(), 2).orElseThrow().getStatus());
                assertEquals(1, calls.get());
            }
        } finally {
            release.countDown();
        }
    }

    private static void assertHierarchyStatus(RunData run, String expected) {
        assertEquals(expected, run.getStatus());
        assertEquals(expected, run.getJobs().get(0).getStatus());
        assertEquals("FAILED".equals(expected) ? "DEAD" : expected,
                run.getJobs().get(0).getTasks().get(0).getStatus());
    }

    @Test
    void realWorkerExecutesPinnedRevisionAndReportsBusinessFailure() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture()) {
            TaskExecutor executor = context -> {
                calls.incrementAndGet();
                if (context.getParameters().path("fail").asBoolean()) {
                    throw new IllegalStateException("business failed");
                }
                context.setResult(parse("{\"answer\":42}"));
            };
            try (WorkerRuntime worker = fixture.worker(executor)) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 1);
                String trigger = fixture.trigger("{\"fail\":false}");
                RunData run = fixture.triggers.fire(trigger);
                fixture.triggers.saveDraft(trigger, new ExecutorConfiguration(fixture.app, "execute", parse("{\"fail\":true}")));
                fixture.triggers.publish(trigger);
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("SUCCESS"));
                RunData saved = fixture.store.getRun(run.getId());
                assertEquals(1, saved.getRevision());
                assertFalse(parse(saved.getConfiguration()).path("parameters").path("fail").asBoolean());
                assertEquals(saved.getId(), saved.getJobs().get(0).getRunId());
                TaskData task = saved.getJobs().get(0).getTasks().get(0);
                assertEquals(saved.getJobs().get(0).getId(), task.getJobId());
                assertEquals(42, parse(task.getResult()).path("answer").asInt());
                assertEquals(1, task.getCurrentAttemptNo());
                assertNotEquals(task.getId(), task.getExecutionId());
                assertEquals(AttemptStatus.SUCCESS, fixture.attempts.find(task.getId(), 1).orElseThrow().getStatus());
                RunData failed = fixture.triggers.fire(trigger);
                await(() -> fixture.store.getRun(failed.getId()).getStatus().equals("FAILED"));
                TaskData failure = fixture.store.getRun(failed.getId()).getJobs().get(0).getTasks().get(0);
                assertTrue(failure.getErrorMessage().contains("business failed"));
                assertTrue(failure.getErrorStackTrace().contains("IllegalStateException"));
                assertEquals(AttemptStatus.FAILED, fixture.attempts.find(failure.getId(), 1).orElseThrow().getStatus());
                assertEquals(2, calls.get());
            }
        }
    }

    @Test
    void startedAndSuccessBeforeDispatchAckAndDuplicateCallbackAreSafe() throws Exception {
        try (Fixture fixture = new Fixture()) {
            CompletableFuture<Void> reports = new CompletableFuture<>();
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                DispatchTask task = (DispatchTask) message.getPayload();
                try {
                    ReportAck started = (ReportAck) connection.request(MessageType.TASK_STARTED,
                            new TaskStarted(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), fixture.workerId, Instant.now()), Duration.ofSeconds(3))
                            .get(4, TimeUnit.SECONDS).getPayload();
                    assertTrue(started.isAccepted());
                    for (int i = 1; i <= 2; i++) {
                        ReportAck result = (ReportAck) connection.request(MessageType.TASK_SUCCESS,
                                new TaskSuccess(task.getJobId(), task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), fixture.workerId, Instant.now(), parse("{\"first\":1}")),
                                Duration.ofSeconds(3)).get(4, TimeUnit.SECONDS).getPayload();
                        assertTrue(result.isAccepted());
                        assertEquals(i == 1 ? ReportDisposition.APPLIED : ReportDisposition.DUPLICATE, result.getDisposition());
                    }
                    reports.complete(null);
                    return CompletableFuture.completedFuture(dispatchAck((DispatchTask) message.getPayload(), true, null));
                } catch (Throwable failure) {
                    reports.completeExceptionally(failure);
                    return CompletableFuture.failedFuture(failure);
                }
            }, Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                RunData run = fixture.triggers.fire(fixture.trigger("{}"));
                reports.get(10, TimeUnit.SECONDS);
                await(() -> fixture.tasks.pendingDispatches() == 0);
                RunData saved = fixture.store.getRun(run.getId());
                assertEquals("SUCCESS", saved.getStatus());
                assertEquals(1, parse(saved.getJobs().get(0).getTasks().get(0).getResult()).path("first").asInt());
            }
        }
    }

    @Test
    void explicitWorkerRejectionAndMissingCandidateFailWithoutStarted() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String trigger = fixture.trigger("{}");
            RunData absent = fixture.triggers.fire(trigger);
            await(() -> fixture.store.getRun(absent.getId()).getStatus().equals("FAILED"));
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) ->
                    CompletableFuture.completedFuture(dispatchAck((DispatchTask) message.getPayload(), false, "queue full")), Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                RunData rejected = fixture.triggers.fire(trigger);
                await(() -> fixture.store.getRun(rejected.getId()).getStatus().equals("FAILED"));
                TaskData task = fixture.store.getRun(rejected.getId()).getJobs().get(0).getTasks().get(0);
                assertNull(task.getStartedTime());
                assertTrue(task.getErrorMessage().contains("queue full"));
            }
        }
    }

    @Test
    void businessFailureRetriesFixedIntervalAndHonorsMaxRetry() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture()) {
            String trigger = fixture.triggerWithPolicy(1, 100, 0);
            try (WorkerRuntime worker = fixture.worker(context -> {
                if (calls.incrementAndGet() == 1) {
                    throw new IllegalStateException("retry once");
                }
                context.setResult(parse("42"));
            })) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 1);
                RunData run = fixture.triggers.fire(trigger);
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("SUCCESS"));

                RunData saved = fixture.store.getRun(run.getId());
                TaskData task = saved.getJobs().get(0).getTasks().get(0);
                assertEquals(2, calls.get());
                assertEquals(1, task.getRetryCount());
                assertEquals("SUCCESS", saved.getJobs().get(0).getStatus());
                assertEquals(run.getJobs().get(0).getTasks().get(0).getExecutionId(), task.getExecutionId());
                assertEquals(2, task.getCurrentAttemptNo());
                List<TaskAttempt> history = fixture.attempts.listByTask(task.getId());
                assertEquals(List.of(AttemptStatus.FAILED, AttemptStatus.SUCCESS),
                        history.stream().map(TaskAttempt::getStatus).toList());
                assertTrue(history.get(0).getErrorMessage().contains("retry once"));
                assertEquals(42, parse(history.get(1).getResult()).asInt());
            }
        }
    }

    @Test
    void confirmedBrokerLocalFailureRetriesAfterWorkerBecomesAvailable() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String trigger = fixture.triggerWithPolicy(1, 300, 0);
            RunData run = fixture.triggers.fire(trigger);
            await(() -> fixture.store.getRun(run.getId()).getStatus().equals("RETRY_WAIT"));
            AtomicInteger calls = new AtomicInteger();
            try (WorkerRuntime worker = fixture.worker(context -> {
                calls.incrementAndGet();
                context.setResult(parse("true"));
            })) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 1);
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("SUCCESS"));
                TaskData task = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals(1, calls.get());
                assertEquals(1, task.getRetryCount());
            }
        }
    }

    @Test
    void timeoutInterruptsRunningBusinessAndWaitsForStoppedReport() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2), Duration.ofSeconds(1))) {
            String trigger = fixture.triggerWithPolicy(0, 0, 350);
            try (WorkerRuntime worker = fixture.worker(context -> {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException expected) {
                    interrupted.countDown();
                }
            })) {
                worker.start();
                await(fixture::hasFreshCapacity);
                RunData run = fixture.triggers.fire(trigger);
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(interrupted.await(5, TimeUnit.SECONDS));
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("FAILED"));
                TaskData task = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals("DEAD", task.getStatus());
                assertNotNull(task.getFinishedTime());
            }
        }
    }

    @Test
    void ignoredInterruptAndExpiredStopConfirmationBecomeUnknownWithoutRetry() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2), Duration.ofMillis(300))) {
            String trigger = fixture.triggerWithPolicy(2, 50, 250);
            try (WorkerRuntime worker = fixture.worker(context -> {
                entered.countDown();
                while (release.getCount() > 0) {
                    try {
                        release.await();
                    } catch (InterruptedException ignored) {
                        // Business code deliberately ignores cancellation.
                    }
                }
            })) {
                worker.start();
                await(fixture::hasFreshCapacity);
                RunData run = fixture.triggers.fire(trigger);
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("UNKNOWN"));
                assertEquals(0, fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getRetryCount());
                release.countDown();
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("FAILED"));
                TaskData stopped = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals(AttemptStatus.TIMED_OUT, fixture.attempts.find(stopped.getId(), 1).orElseThrow().getStatus());
                assertEquals(0, stopped.getRetryCount());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void workerDisconnectDuringExecutionBecomesUnknownWithoutRetry() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        try (Fixture fixture = new Fixture()) {
            String trigger = fixture.triggerWithPolicy(1, 0, 0);
            WorkerRuntime worker = fixture.worker(context -> {
                entered.countDown();
                new CountDownLatch(1).await();
            });
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            RunData run = fixture.triggers.fire(trigger);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            worker.close();
            await(() -> fixture.store.getRun(run.getId()).getStatus().equals("UNKNOWN"));
            assertEquals(0, fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0).getRetryCount());
        }
    }

    @Test
    void networkTimeoutAfterAssignmentDoesNotRetryOrChangeWorker() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofMillis(350))) {
            String trigger = fixture.triggerWithPolicy(2, 50, 0);
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                if (message.getType() == MessageType.DISPATCH_TASK) {
                    return new CompletableFuture<DispatchAck>();
                }
                return CompletableFuture.completedFuture(new RegisterAck(true, null, fixture.app, "broker"));
            }, Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                RunData run = fixture.triggers.fire(trigger);
                await(() -> fixture.store.getRun(run.getId()).getStatus().equals("UNKNOWN"));
                TaskData task = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals(0, task.getRetryCount());
                assertEquals(fixture.workerId, task.getWorkerId());
            }
        }
    }

    @Test
    void explicitWorkerRejectionBeforeStartedRetriesWithExponentialPolicy() throws Exception {
        try (Fixture fixture = new Fixture()) {
            java.util.concurrent.BlockingQueue<DispatchTask> deliveries = new java.util.concurrent.LinkedBlockingQueue<>();
            AtomicInteger bodyStarts = new AtomicInteger();
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                DispatchTask delivery = (DispatchTask) message.getPayload();
                deliveries.add(delivery);
                return CompletableFuture.completedFuture(dispatchAck(delivery, delivery.getAttemptNo() > 1,
                        delivery.getAttemptNo() == 1 ? "worker capacity rejected before Handler start" : null));
            }, Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                String trigger = fixture.triggers.create("exponential rejection retry").getId();
                fixture.triggers.saveDraft(trigger, Json.read(Json.write(Map.of(
                        "applicationName", fixture.app,
                        "executorName", "execute",
                        "retry", Map.of("type", "EXPONENTIAL", "maxAttempts", 2,
                                "baseDelayMillis", 700, "maxDelayMillis", 1400,
                                "multiplier", 2, "jitterRatio", 0))), ExecutorConfiguration.class));
                fixture.triggers.publish(trigger);
                fixture.triggers.setEnabled(trigger, true);
                RunData run = fixture.triggers.fire(trigger);
                DispatchTask first = deliveries.poll(5, TimeUnit.SECONDS);
                assertNotNull(first);
                await(() -> "RETRY_WAIT".equals(fixture.store.getRun(run.getId()).getJobs().get(0)
                        .getTasks().get(0).getStatus()));
                TaskData waiting = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                TaskAttempt rejected = fixture.attempts.find(first.getTaskId(), 1).orElseThrow();
                assertEquals(AttemptStatus.FAILED, rejected.getStatus());
                assertEquals("DISPATCH_REJECTED", rejected.getErrorCode());
                assertNull(rejected.getStartedTime());
                assertNotNull(waiting.getNextRetryAt());
                assertEquals(700, Duration.between(rejected.getFinishedTime(), waiting.getNextRetryAt()).toMillis());
                assertEquals(0, bodyStarts.get());
                assertEquals(1, fixture.attempts.listByTask(first.getTaskId()).size());

                DispatchTask second = deliveries.poll(5, TimeUnit.SECONDS);
                assertNotNull(second);
                assertEquals(first.getTaskId(), second.getTaskId());
                assertEquals(first.getExecutionId(), second.getExecutionId());
                assertEquals(2, second.getAttemptNo());
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_STARTED,
                        new TaskStarted(second.getJobId(), second.getTaskId(), second.getExecutionId(),
                                second.getAttemptNo(), second.getFencingToken(), fixture.workerId, Instant.now())).getDisposition());
                bodyStarts.incrementAndGet();
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_SUCCESS,
                        new TaskSuccess(second.getJobId(), second.getTaskId(), second.getExecutionId(),
                                second.getAttemptNo(), second.getFencingToken(), fixture.workerId, Instant.now(), parse("42"))).getDisposition());
                assertEquals("SUCCESS", fixture.store.getRun(run.getId()).getStatus());
                assertEquals(1, bodyStarts.get());
                List<TaskAttempt> history = fixture.attempts.listByTask(first.getTaskId());
                assertEquals(2, history.size());
                assertEquals(AttemptStatus.SUCCESS, history.get(1).getStatus());
                assertFalse(history.get(1).getStartedTime().isBefore(waiting.getNextRetryAt()));
                assertNull(history.get(0).getStartedTime());
            }
        }
    }

    @Test
    void sameWorkerOldAttemptCannotCompleteRetryAndCurrentUnknownAcceptsEvidence() throws Exception {
        try (Fixture fixture = new Fixture()) {
            java.util.concurrent.BlockingQueue<DispatchTask> deliveries = new java.util.concurrent.LinkedBlockingQueue<>();
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                DispatchTask task = (DispatchTask) message.getPayload();
                deliveries.add(task);
                return CompletableFuture.completedFuture(dispatchAck(task, true, null));
            }, Duration.ofMillis(50))) {
                worker.start();
                fixture.register(worker);
                RunData run = fixture.triggers.fire(fixture.triggerWithPolicy(1, 100, 0));
                DispatchTask first = deliveries.poll(5, TimeUnit.SECONDS);
                assertNotNull(first);
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_STARTED,
                        new TaskStarted(first.getJobId(), first.getTaskId(), first.getExecutionId(),
                                first.getAttemptNo(), first.getFencingToken(), fixture.workerId, Instant.now())).getDisposition());
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_FAILED,
                        new TaskFailed(first.getJobId(), first.getTaskId(), first.getExecutionId(),
                                first.getAttemptNo(), first.getFencingToken(), fixture.workerId, Instant.now(), "first failed", "trace", true))
                        .getDisposition());
                DispatchTask second = deliveries.poll(5, TimeUnit.SECONDS);
                assertNotNull(second);
                assertEquals(first.getExecutionId(), second.getExecutionId());
                assertEquals(2, second.getAttemptNo());
                await(() -> fixture.tasks.pendingDispatches() == 0);
                String before = Json.write(fixture.store.getRun(run.getId()));
                String historyBefore = Json.write(fixture.attempts.listByTask(first.getTaskId()));
                ReportAck old = report(worker, MessageType.TASK_SUCCESS,
                        new TaskSuccess(first.getJobId(), first.getTaskId(), first.getExecutionId(),
                                first.getAttemptNo(), first.getFencingToken(), fixture.workerId, Instant.now(), parse("1")));
                assertEquals(ReportDisposition.REJECTED, old.getDisposition());
                assertEquals(before, Json.write(fixture.store.getRun(run.getId())));
                ReportAck oldFailure = report(worker, MessageType.TASK_FAILED,
                        new TaskFailed(first.getJobId(), first.getTaskId(), first.getExecutionId(),
                                first.getAttemptNo(), first.getFencingToken(), fixture.workerId, Instant.now(), "first failed", "trace", true));
                assertEquals(ReportDisposition.REJECTED, oldFailure.getDisposition());
                assertEquals(before, Json.write(fixture.store.getRun(run.getId())));
                assertEquals(historyBefore, Json.write(fixture.attempts.listByTask(first.getTaskId())));
                assertEquals(AttemptStatus.FAILED, fixture.attempts.find(first.getTaskId(), 1).orElseThrow().getStatus());
                ReportAck future = report(worker, MessageType.TASK_STARTED,
                        new TaskStarted(second.getJobId(), second.getTaskId(), second.getExecutionId(),
                                second.getAttemptNo() + 1, second.getFencingToken(), fixture.workerId, Instant.now()));
                assertEquals(ReportDisposition.REJECTED, future.getDisposition());
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_STARTED,
                        new TaskStarted(second.getJobId(), second.getTaskId(), second.getExecutionId(),
                                second.getAttemptNo(), second.getFencingToken(), fixture.workerId, Instant.now())).getDisposition());
                TaskData active = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
                assertTrue(fixture.store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.CONNECTION_UNKNOWN,
                        active, fixture.workerId, Instant.now(), "test lost evidence").withScope(fixture.store.runForTask(active.getId()).getScope())).isApplied());
                assertEquals("UNKNOWN", fixture.store.getRun(run.getId()).getStatus());
                TaskSuccess success = new TaskSuccess(second.getJobId(), second.getTaskId(), second.getExecutionId(),
                        second.getAttemptNo(), second.getFencingToken(), fixture.workerId, Instant.now(), parse("{\"answer\":42}"));
                assertEquals(ReportDisposition.APPLIED, report(worker, MessageType.TASK_SUCCESS, success).getDisposition());
                String finished = Json.write(fixture.store.getRun(run.getId()));
                assertEquals(ReportDisposition.DUPLICATE, report(worker, MessageType.TASK_SUCCESS, success).getDisposition());
                assertEquals(finished, Json.write(fixture.store.getRun(run.getId())));
                assertEquals("SUCCESS", fixture.store.getRun(run.getId()).getStatus());
                assertEquals(ReportDisposition.REJECTED, report(worker, MessageType.TASK_SUCCESS,
                        new TaskSuccess(second.getJobId(), second.getTaskId(), second.getExecutionId(),
                                second.getAttemptNo(), second.getFencingToken(), fixture.workerId, Instant.now(), parse("99"))).getDisposition());
                assertEquals(finished, Json.write(fixture.store.getRun(run.getId())));
            }
        }
    }

    private static ReportAck report(RpcClient worker, MessageType type, Payload payload) throws Exception {
        return (ReportAck) worker.connection().orElseThrow().request(type, payload, Duration.ofSeconds(3))
                .get(4, TimeUnit.SECONDS).getPayload();
    }

    private static DispatchAck dispatchAck(DispatchTask task, boolean accepted, String message) {
        return new DispatchAck(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), accepted, message);
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(condition.getAsBoolean(), "condition did not become true before deadline");
    }

    private static final class Fixture implements AutoCloseable {
        private final IsolatedDatabase database = new IsolatedDatabase("p4_m2_ordinary_");
        private final dev.asteria.storage.TestBrokerResources broker;
        private final String app = "m4-" + UUID.randomUUID();
        private final String workerId = UUID.randomUUID().toString();
        private final JdbcTaskStore store;
        private final TaskAttemptRepository attempts;
        private final WorkerRegistry registry;
        private final TaskService tasks;
        private final TriggerService triggers;
        private final RpcServer server;
        private final JdbcTemplate jdbc;

        private Fixture() {
            this(Duration.ofSeconds(5));
        }

        private Fixture(Duration requestTimeout) {
            this(requestTimeout, Duration.ofSeconds(30));
        }

        private Fixture(Duration requestTimeout, Duration stopConfirmationTimeout) {
            this(requestTimeout, stopConfirmationTimeout, true);
        }

        private Fixture(Duration requestTimeout, Duration stopConfirmationTimeout, boolean startMaintenance) {
            this(requestTimeout, stopConfirmationTimeout, startMaintenance,
                    Duration.ofSeconds(30), Duration.ofSeconds(30));
        }

        private Fixture(Duration requestTimeout, Duration stopConfirmationTimeout, boolean startMaintenance,
                        Duration heartbeatTimeout, Duration leaseDuration) {
            var source = database.source();
            jdbc = new JdbcTemplate(source);
            broker = new dev.asteria.storage.TestBrokerResources(source, "test-broker", List.of("test-broker"));
            store = broker.newTaskStore(leaseDuration);
            attempts = new TaskAttemptRepository(source);
            registry = new WorkerRegistry("test-broker", new JdbcRegistrationStore(source, broker.getSession()), Clock.systemUTC(),
                    heartbeatTimeout, Duration.ofMillis(100));
            tasks = new TaskService(store, registry, Clock.systemUTC(), requestTimeout, stopConfirmationTimeout);
            triggers = new TriggerService(store, tasks, Clock.systemUTC());
            server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), tasks);
            server.start();
            if (startMaintenance) {
                tasks.start();
            }
        }

        private String trigger(String parameters) {
            String id = triggers.create("ordinary").getId();
            triggers.saveDraft(id, new ExecutorConfiguration(app, "execute", parse(parameters)));
            triggers.publish(id);
            triggers.setEnabled(id, true);
            return id;
        }

        private String triggerWithPolicy(int maxRetry, long retryIntervalMillis, long timeoutMillis) {
            String id = triggers.create("ordinary retry").getId();
            triggers.saveDraft(id, Json.read(Json.write(Map.of(
                    "applicationName", app,
                    "executorName", "execute",
                    "retry", Map.of("maxRetry", maxRetry, "retryIntervalMillis", retryIntervalMillis),
                    "timeoutMillis", timeoutMillis)), ExecutorConfiguration.class));
            triggers.publish(id);
            triggers.setEnabled(id, true);
            return id;
        }

        private WorkerRuntime worker(TaskExecutor executor) {
            return worker(executor, server.address());
        }

        private WorkerRuntime worker(TaskExecutor executor, InetSocketAddress endpoint) {
            return new WorkerRuntime(workerId, app, "localhost", 0, Map.of(),
                    new WorkerContext(new ExecutorRegistry(Map.of("execute", executor)), 1, 2), List.of(endpoint),
                    Duration.ofMillis(100), Duration.ofMillis(50), Duration.ofSeconds(3));
        }

        private void register(RpcClient worker) throws Exception {
            await(() -> worker.connection().isPresent());
            RegisterAck ack = (RegisterAck) worker.connection().orElseThrow().request(MessageType.REGISTER,
                    new Register(workerId, app, "localhost", 0, java.util.Set.of("execute"), Map.of(), 1, 2),
                    Duration.ofSeconds(3)).get(4, TimeUnit.SECONDS).getPayload();
            assertTrue(ack.isAccepted());
            HeartbeatAck capacity = (HeartbeatAck) worker.connection().orElseThrow().request(MessageType.HEARTBEAT,
                    new Heartbeat(workerId, 0, 0, 2, Instant.now()), Duration.ofSeconds(3))
                    .get(4, TimeUnit.SECONDS).getPayload();
            assertTrue(capacity.isAccepted());
        }

        private boolean hasFreshCapacity() {
            long nowNanos = registry.metricsTimeNanos();
            return registry.onlineWorkers().stream()
                    .anyMatch(worker -> worker.hasFreshCapacity(nowNanos, Duration.ofSeconds(1).toNanos()));
        }

        @Override
        public void close() throws Exception {
            AcceptanceCleanup.closeAll(List.of(tasks, server, registry, broker, database));
        }
    }
}
