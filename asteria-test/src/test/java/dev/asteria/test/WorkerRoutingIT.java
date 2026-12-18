package dev.asteria.test;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.asteria.broker.task.AdmissionMetrics;
import dev.asteria.broker.task.DelaySettings;
import dev.asteria.broker.task.TaskService;
import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.trigger.RetryConfiguration;
import dev.asteria.broker.trigger.TriggerService;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.broker.worker.selection.AdaptiveSettings;
import dev.asteria.broker.worker.selection.AdmissionSettings;
import dev.asteria.broker.worker.selection.DispatchOptions;
import dev.asteria.broker.worker.selection.TagFilter;
import dev.asteria.broker.worker.selection.WorkerSelectionService;
import dev.asteria.broker.workflow.WorkflowConfiguration;
import dev.asteria.broker.workflow.WorkflowService;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.DispatchAck;
import dev.asteria.protocol.payload.DispatchTask;
import dev.asteria.protocol.payload.Heartbeat;
import dev.asteria.protocol.payload.HeartbeatAck;
import dev.asteria.protocol.payload.Register;
import dev.asteria.protocol.payload.RegisterAck;
import dev.asteria.remote.RpcClient;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.JdbcRegistrationStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.DelayReason;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskData;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.TaskExecutor;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRoutingIT {
    @Test
    void admissionDelaysAnOverloadedAppointTargetWithoutAttemptOrRetryAndKeepsNoEligibleBehavior() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger calls = new AtomicInteger();
            WorkerContext pool = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> calls.incrementAndGet())), 1, 2);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try (WorkerRuntime appointed = fixture.worker("appointed", Map.of(), pool, Duration.ofMillis(50));
                 WorkerRuntime alternative = fixture.worker("alternative", Map.of(),
                         context -> context.setResult(Json.tree(true)), Duration.ofMillis(50))) {
                holdPool(pool, entered, release);
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                appointed.start();
                alternative.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2 && fixture.workerSnapshot("appointed").getActiveCount() == 1);
                String overloaded = fixture.trigger(options("APPOINT", null, "appointed", List.of()));
                RunData waiting = fixture.triggers.fire(overloaded);
                TaskData original = task(waiting);
                TaskData available = fixture.completed(fixture.trigger(DispatchOptions.random()), "SUCCESS");
                assertEquals("alternative", available.getWorkerId());
                TaskData noEligible = fixture.completed(fixture.trigger(options("APPOINT", null, "missing", List.of())), "FAILED");
                assertNull(noEligible.getWorkerId());
                assertTrue(noEligible.getErrorMessage().contains("No eligible Worker"));
                assertTrue(fixture.attempts(noEligible).isEmpty());
                TaskData deferred = awaitDelayed(() -> task(fixture.store.getRun(waiting.getId())),
                        DelayReason.TEMPORARILY_OVERLOADED, 2);
                assertDeferredSnapshot(original, deferred);
                assertTrue(fixture.attempts(original).isEmpty());
                assertEquals(0, calls.get());

                String withDeadline = fixture.trigger(new ExecutorConfiguration(fixture.app, "orders", Json.tree(Map.of()),
                        options("APPOINT", null, "appointed", List.of()), null, new RetryConfiguration(2, 100), 500L));
                TaskData expired = fixture.completed(withDeadline, "FAILED");
                assertNull(expired.getStartedTime());
                assertEquals(0, expired.getRetryCount());
                assertEquals(DelayReason.TEMPORARILY_OVERLOADED, expired.getDelayReason());
                assertNull(expired.getNextDispatchAt());
                assertTrue(fixture.attempts(expired).isEmpty());

                release.countDown();
                TaskData finished = fixture.completedRun(waiting, "SUCCESS");
                assertEquals(original.getExecutionId(), finished.getExecutionId());
                assertEquals(0, finished.getRetryCount());
                assertEquals("appointed", finished.getWorkerId());
                var history = fixture.attempts(finished);
                assertEquals(1, history.size());
                assertFalse(history.get(0).getDispatchedTime().isBefore(deferred.getNextDispatchAt()));
                assertTrue(finished.getDelayCount() >= deferred.getDelayCount());
                assertNull(finished.getNextDispatchAt());
                assertEquals(1, calls.get());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void prefetchQueuesOneAppointedTaskAndResumesTheNextOnlyWhenDue() throws Exception {
        var settings = new AdmissionSettings(true, .90, .85, Duration.ofSeconds(9), true, 1);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        try (Fixture fixture = new Fixture(Duration.ofSeconds(30), settings)) {
            WorkerContext pool = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> calls.incrementAndGet())), 1, 3);
            try (WorkerRuntime worker = fixture.worker("fixed", Map.of(), pool, Duration.ofMillis(50))) {
                holdPool(pool, entered, release);
                try {
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                    worker.start();
                    await(() -> !fixture.registry.onlineWorkers().isEmpty()
                            && fixture.workerSnapshot("fixed").getActiveCount() == 1);
                    String trigger = fixture.trigger(options("APPOINT", null, "fixed", List.of()));
                    RunData first = fixture.triggers.fire(trigger);
                    await(() -> fixture.workerSnapshot("fixed").getQueuedCount() == 1);
                    RunData next = fixture.triggers.fire(trigger);
                    TaskData delayed = awaitDelayed(() -> task(fixture.store.getRun(next.getId())),
                            DelayReason.TEMPORARILY_OVERLOADED, 1);
                    assertTrue(fixture.attempts(delayed).isEmpty());
                    assertEquals(0, calls.get());
                    release.countDown();
                    fixture.assertSelection(fixture.completedRun(first, "SUCCESS"), "fixed");
                    TaskData finished = fixture.completedRun(next, "SUCCESS");
                    fixture.assertSelection(finished, "fixed");
                    assertEquals(delayed.getExecutionId(), finished.getExecutionId());
                    assertEquals(0, finished.getRetryCount());
                    var attempts = fixture.attempts(finished);
                    assertEquals(1, attempts.size());
                    assertFalse(attempts.get(0).getDispatchedTime().isBefore(delayed.getNextDispatchAt()));
                    assertEquals(2, calls.get());
                } finally {
                    release.countDown();
                }
            }
        }
    }

    @Test
    void dueRetryWaitsForCapacityWithoutChangingDueTimeBudgetOrAttemptHistory() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch firstStarted = new CountDownLatch(1);
            CountDownLatch failFirst = new CountDownLatch(1);
            CountDownLatch blocked = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            WorkerContext pool = new WorkerContext(new ExecutorRegistry(Map.of("orders", context -> {
                if (calls.incrementAndGet() == 1) {
                    firstStarted.countDown();
                    assertTrue(failFirst.await(10, TimeUnit.SECONDS));
                    throw new IllegalStateException("explicit first failure");
                }
                context.setResult(Json.tree("retry done"));
            })), 1, 2);
            try (WorkerRuntime worker = fixture.worker("retry-target", Map.of(), pool, Duration.ofMillis(50))) {
                worker.start();
                await(() -> fixture.registry.onlineWorkers().size() == 1);
                String trigger = fixture.trigger(new ExecutorConfiguration(fixture.app, "orders", Json.tree(Map.of()),
                        options("APPOINT", null, "retry-target", List.of()), null, new RetryConfiguration(2, 1000), 30_000L));
                RunData run = fixture.triggers.fire(trigger);
                assertTrue(firstStarted.await(5, TimeUnit.SECONDS));
                holdPool(pool, blocked, release);
                await(() -> fixture.workerSnapshot("retry-target").getActiveCount() == 1
                        && fixture.workerSnapshot("retry-target").getQueuedCount() == 1);
                failFirst.countDown();
                assertTrue(blocked.await(5, TimeUnit.SECONDS));
                await(() -> "RETRY_WAIT".equals(task(fixture.store.getRun(run.getId())).getStatus()));
                TaskData waiting = task(fixture.store.getRun(run.getId()));
                assertEquals(1, waiting.getRetryCount());
                var firstHistory = fixture.attempts(waiting);
                assertEquals(1, firstHistory.size());
                assertEquals("FAILED", firstHistory.get(0).getStatus().name());

                TaskData delayedRetry = awaitDelayed(() -> task(fixture.store.getRun(run.getId())),
                        DelayReason.TEMPORARILY_OVERLOADED, waiting.getDelayCount() + 1);
                assertDeferredSnapshot(waiting, delayedRetry);
                assertFalse(delayedRetry.getNextDispatchAt().isBefore(waiting.getNextRetryAt()));
                assertEquals(Json.write(firstHistory), Json.write(fixture.attempts(waiting)));
                assertEquals(1, calls.get());

                release.countDown();
                TaskData finished = fixture.completedRun(run, "SUCCESS");
                assertEquals(waiting.getExecutionId(), finished.getExecutionId());
                assertEquals(waiting.getRetryCount(), finished.getRetryCount());
                assertEquals(waiting.getTimeoutAt(), finished.getTimeoutAt());
                var history = fixture.attempts(finished);
                assertEquals(List.of(1, 2), history.stream().map(TaskAttempt::getAttemptNo).toList());
                assertEquals(Json.write(firstHistory.get(0)), Json.write(history.get(0)));
                assertEquals("SUCCESS", history.get(1).getStatus().name());
                assertFalse(history.get(1).getDispatchedTime().isBefore(delayedRetry.getNextDispatchAt()));
                assertEquals(2, calls.get());
            } finally {
                failFirst.countDown();
                release.countDown();
            }
        }
    }

    @Test
    void broadcastDefersOnlyTheFixedOverloadedTarget() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger calls = new AtomicInteger();
            WorkerContext pool = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> calls.incrementAndGet())), 1, 2);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try (WorkerRuntime busy = fixture.worker("broadcast-busy", Map.of(), pool, Duration.ofMillis(50));
                 WorkerRuntime free = fixture.worker("broadcast-free", Map.of(), context -> { }, Duration.ofMillis(50))) {
                holdPool(pool, entered, release);
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                busy.start();
                free.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2
                        && fixture.workerSnapshot("broadcast-busy").getActiveCount() == 1);
                RunData run = fixture.triggers.fire(fixture.broadcastTrigger());
                TaskData waiting = broadcastTask(run, "broadcast-busy");
                await(() -> "SUCCESS".equals(broadcastTask(fixture.store.getRun(run.getId()), "broadcast-free").getStatus()));
                assertDeferredSnapshot(waiting, awaitDelayed(
                        () -> broadcastTask(fixture.store.getRun(run.getId()), "broadcast-busy"),
                        DelayReason.TEMPORARILY_OVERLOADED, 1));
                assertTrue(fixture.attempts(waiting).isEmpty());
                assertEquals("READY", fixture.store.getRun(run.getId()).getStatus());

                try (WorkerRuntime late = fixture.worker("broadcast-late", Map.of(),
                        context -> fail("New Worker must not be added to a fixed Broadcast"), Duration.ofMillis(50))) {
                    late.start();
                    await(() -> fixture.registry.onlineWorkers().size() == 3);
                    release.countDown();
                    await(() -> "SUCCESS".equals(fixture.store.getRun(run.getId()).getStatus()));
                    var completed = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks();
                    assertEquals(List.of("broadcast-busy", "broadcast-free"), completed.stream().map(TaskData::getWorkerId).toList());
                    assertEquals(List.of(1, 1), completed.stream().map(item -> fixture.attempts(item).size()).toList());
                    assertEquals(0, broadcastTask(fixture.store.getRun(run.getId()), "broadcast-busy").getRetryCount());
                    assertEquals(1, calls.get());
                }
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void workflowSuccessorWaitsForCapacityThenExecutesOnce() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger successorCalls = new AtomicInteger();
            WorkerContext pool = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> successorCalls.incrementAndGet())), 1, 2);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try (WorkerRuntime busy = fixture.worker("workflow-busy", Map.of(), pool, Duration.ofMillis(50));
                 WorkerRuntime free = fixture.worker("workflow-free", Map.of(), context -> { }, Duration.ofMillis(50))) {
                holdPool(pool, entered, release);
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                busy.start();
                free.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2
                        && fixture.workerSnapshot("workflow-busy").getActiveCount() == 1);
                WorkflowService workflows = new WorkflowService(fixture.store, Clock.systemUTC());
                String id = workflows.create("admission workflow", "P5-M2").getId();
                workflows.saveDraft(id, Json.read("""
                        {"nodes":[{"nodeKey":"start","type":"START"},
                          {"nodeKey":"first","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"orders",
                            "dispatch":{"loadBalanceType":"APPOINT","workerId":"workflow-free"}}},
                          {"nodeKey":"next","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"orders",
                            "dispatch":{"loadBalanceType":"APPOINT","workerId":"workflow-busy"}}},
                          {"nodeKey":"end","type":"END"}],
                         "edges":[{"sourceNodeKey":"start","targetNodeKey":"first"},
                           {"sourceNodeKey":"first","targetNodeKey":"next"},
                           {"sourceNodeKey":"next","targetNodeKey":"end"}]}
                        """.formatted(fixture.app, fixture.app), WorkflowConfiguration.class));
                int revision = workflows.publish(id);
                ExecutorConfiguration target = Json.read(Json.write(Map.of("targetType", "WORKFLOW",
                        "workflowId", id, "workflowRevision", revision)), ExecutorConfiguration.class);
                RunData run = fixture.triggers.fire(fixture.trigger(target));
                await(() -> fixture.store.getRun(run.getId()).getJobs().stream().anyMatch(job -> "next".equals(job.getNodeKey())
                        && job.getTasks().size() == 1));
                TaskData next = awaitDelayed(() -> workflowTask(fixture.store.getRun(run.getId()), "next"),
                        DelayReason.TEMPORARILY_OVERLOADED, 1);
                RunData delayed = fixture.store.getRun(run.getId());
                assertEquals("SUCCESS", workflowTask(delayed, "first").getStatus());
                assertEquals("READY", delayed.getStatus());
                assertEquals("DELAYED", next.getStatus());
                assertTrue(fixture.attempts(next).isEmpty());
                assertEquals(0, successorCalls.get());

                release.countDown();
                await(() -> "SUCCESS".equals(fixture.store.getRun(run.getId()).getStatus()));
                RunData finished = fixture.store.getRun(run.getId());
                assertEquals(next.getId(), workflowTask(finished, "next").getId());
                assertEquals(1, fixture.attempts(workflowTask(finished, "first")).size());
                assertEquals(1, fixture.attempts(workflowTask(finished, "next")).size());
                assertEquals(1, successorCalls.get());
            } finally {
                release.countDown();
            }
        }
    }

    private static TaskData broadcastTask(RunData run, String target) {
        return run.getJobs().get(0).getTasks().stream().filter(task -> target.equals(task.getTargetWorkerId()))
                .findFirst().orElseThrow();
    }

    private static TaskData workflowTask(RunData run, String nodeKey) {
        return run.getJobs().stream().filter(job -> nodeKey.equals(job.getNodeKey())).findFirst().orElseThrow().getTasks().get(0);
    }

    @Test
    void missingAndExpiredCapacityWaitForFreshBaseHeartbeatOnTheOriginalConnection() throws Exception {
        Duration maxAge = Duration.ofSeconds(3);
        try (Fixture fixture = new Fixture(Duration.ofSeconds(30), new AdmissionSettings(true, 0.90, 0.85, maxAge))) {
            String id = "heartbeat-controlled";
            CompletableFuture<DispatchTask> dispatched = new CompletableFuture<>();
            try (RpcClient client = new RpcClient(fixture.server.address(), (connection, request) -> {
                DispatchTask dispatch = (DispatchTask) request.getPayload();
                dispatched.complete(dispatch);
                return CompletableFuture.completedFuture(new DispatchAck(dispatch.getTaskId(), dispatch.getExecutionId(),
                        dispatch.getAttemptNo(), dispatch.getFencingToken(), true, null));
            }, Duration.ofMillis(50))) {
                client.start();
                register(client, fixture.app, id);
                String trigger = fixture.trigger(options("APPOINT", null, id, List.of()));
                RunData missing = fixture.triggers.fire(trigger);
                assertDeferredSnapshot(task(missing), awaitDelayed(() -> task(fixture.store.getRun(missing.getId())),
                        DelayReason.CAPACITY_SNAPSHOT_UNAVAILABLE, 1));
                assertFalse(dispatched.isDone());

                sendIdleHeartbeat(client, id);
                assertEquals(task(missing).getId(), dispatched.get(5, TimeUnit.SECONDS).getTaskId());
                await(() -> "DISPATCHED".equals(task(fixture.store.getRun(missing.getId())).getStatus()));
                long firstHeartbeatAccepted = System.nanoTime();
                await(() -> System.nanoTime() - firstHeartbeatAccepted >= maxAge.toNanos());
                assertTrue(fixture.registry.connection(id).isPresent());

                RunData expired = fixture.triggers.fire(trigger);
                assertDeferredSnapshot(task(expired), awaitDelayed(() -> task(fixture.store.getRun(expired.getId())),
                        DelayReason.CAPACITY_SNAPSHOT_UNAVAILABLE, 1));
                assertTrue(fixture.attempts(task(expired)).isEmpty());

                sendIdleHeartbeat(client, id);
                await(() -> "DISPATCHED".equals(task(fixture.store.getRun(expired.getId())).getStatus()));
                assertEquals(1, fixture.attempts(task(expired)).size());
            }
        }
    }

    @Test
    void maintenanceMovesPastAFullPageOfDeferredTasks() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Set<String> routes = new TreeSet<>();
            for (int index = 0; index < 66; index++) {
                routes.add("route-" + index);
            }
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            WorkerContext pool = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> fail("A deferred task must not enter the busy pool"))), 1, 2);
            try (WorkerRuntime busy = fixture.worker("page-busy", Map.of("route", routes), pool, Duration.ofMillis(50))) {
                holdPool(pool, entered, release);
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                busy.start();
                await(() -> fixture.registry.onlineWorkers().size() == 1 && fixture.workerSnapshot("page-busy").getActiveCount() == 1);
                TreeMap<String, RunData> byTaskId = new TreeMap<>();
                Map<String, String> routeByTaskId = new HashMap<>();
                for (String route : routes) {
                    String trigger = fixture.trigger(options("RANDOM", null, null, List.of(new TagFilter("route", "equals", route))));
                    RunData run = fixture.store.createRun(trigger, Instant.now());
                    String taskId = task(run).getId();
                    byTaskId.put(taskId, run);
                    routeByTaskId.put(taskId, route);
                }
                String lastTaskId = byTaskId.lastKey();
                try (WorkerRuntime lastRoute = fixture.worker("page-free", Map.of("route", Set.of(routeByTaskId.get(lastTaskId))),
                        context -> context.setResult(Json.tree(true)), Duration.ofMillis(50))) {
                    lastRoute.start();
                    fixture.assertSelection(fixture.completedRun(byTaskId.get(lastTaskId), "SUCCESS"), "page-free");
                    await(() -> fixture.jdbc.queryForObject("""
                            SELECT COUNT(*) FROM ast_tasks WHERE status IN ('READY','DELAYED')
                              AND retry_count=0 AND delay_count>0
                            """, Integer.class) == 65);
                    assertEquals(1, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts", Integer.class));
                }
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void fullBrokerDispatchQueueLeavesImmediatelySubmittedTaskPending() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(30), AdmissionSettings.defaults(),
                Duration.ofSeconds(20), false)) {
            String trigger = fixture.trigger(DispatchOptions.random());
            List<RunData> runs = new ArrayList<>();
            for (int index = 0; index < 261; index++) {
                runs.add(fixture.store.createRun(trigger, Instant.now()));
            }
            CountDownLatch onWire = new CountDownLatch(4);
            try (RpcClient worker = new RpcClient(fixture.server.address(), (connection, message) -> {
                onWire.countDown();
                return new CompletableFuture<>();
            }, Duration.ofMillis(50))) {
                worker.start();
                register(worker, fixture.app, "hold-dispatch-acks");
                sendIdleHeartbeat(worker, "hold-dispatch-acks");
                runs.subList(0, 4).forEach(fixture.tasks::dispatch);
                assertTrue(onWire.await(6, TimeUnit.SECONDS), "All dispatcher threads must be waiting for an RPC ACK");
                runs.subList(4, 260).forEach(fixture.tasks::dispatch);
                assertEquals(260, fixture.tasks.pendingDispatches(), "All dispatcher threads and queue slots are occupied");

                RunData deferred = runs.get(260);
                TaskData original = task(deferred);
                fixture.tasks.dispatch(deferred);
                TaskData saved = awaitDelayed(() -> task(fixture.store.getRun(deferred.getId())),
                        DelayReason.BROKER_DISPATCH_QUEUE_FULL, 1);
                assertDeferredSnapshot(original, saved);
                assertEquals(1, saved.getDelayCount());
                assertTrue(fixture.attempts(original).isEmpty());
            }
        }
    }

    private static void sendIdleHeartbeat(RpcClient client, String id) throws Exception {
        assertTrue(((HeartbeatAck) client.connection().orElseThrow().request(MessageType.HEARTBEAT,
                new Heartbeat(id, 0, 0, 2, Instant.now()), Duration.ofSeconds(3)).get().getPayload()).isAccepted());
    }

    private static void holdPool(WorkerContext pool, CountDownLatch entered, CountDownLatch release) {
        pool.execute(() -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static TaskData awaitDelayed(Supplier<TaskData> readTask, DelayReason reason, long minimumCount) throws Exception {
        AtomicReference<TaskData> observed = new AtomicReference<>();
        await(() -> {
            TaskData task = readTask.get();
            if (!"DELAYED".equals(task.getStatus()) || task.getDelayReason() != reason || task.getDelayCount() < minimumCount) {
                return false;
            }
            observed.set(task);
            return true;
        });
        return observed.get();
    }

    private static void assertDeferredSnapshot(TaskData original, TaskData delayed) {
        assertEquals("DELAYED", delayed.getStatus());
        assertTrue(delayed.getVersion() > original.getVersion());
        assertTrue(delayed.getDelayCount() > original.getDelayCount());
        assertTrue(delayed.getNextDispatchAt().isAfter(delayed.getUpdatedTime()));
        List<String> allowedChanges = List.of("status", "version", "updatedTime", "nextDispatchAt", "delayReason", "delayCount");
        ObjectNode previous = Json.read(Json.write(original), ObjectNode.class);
        ObjectNode current = Json.read(Json.write(delayed), ObjectNode.class);
        previous.remove(allowedChanges);
        current.remove(allowedChanges);
        assertEquals(previous, current, "Delay may only change Task state and delay metadata");
    }

    @Test
    void adaptiveStartKeepsLocalLoadAndAppliedTerminalReleasesBeforeNextHeartbeat() throws Exception {
        String id = "adaptive-inflight";
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(id, Map.of(), context -> {
                 started.countDown();
                 if (!release.await(5, TimeUnit.SECONDS)) {
                     throw new IllegalStateException("Handler was not released");
                 }
                 context.setResult(Json.tree(true));
             }, Duration.ofSeconds(3))) {
            String trigger = fixture.trigger(options("ADAPTIVE", null, null, List.of()));
            worker.start();
            await(() -> fixture.registry.onlineWorkers().stream().anyMatch(w ->
                    w.hasFreshCapacity(System.nanoTime(), TimeUnit.SECONDS.toNanos(1))));
            var snapshot = fixture.workerSnapshot(id);
            var load = snapshot.adaptiveLoad();
            assertEquals(0, load.outstanding());
            RunData run = fixture.triggers.fire(trigger);
            try {
                assertTrue(started.await(2, TimeUnit.SECONDS));
                assertEquals("RUNNING", task(fixture.store.getRun(run.getId())).getStatus());
                assertEquals(1, load.outstanding());
            } finally {
                release.countDown();
            }
            fixture.assertSelection(fixture.completedRun(run, "SUCCESS"), id);
            await(() -> load.outstanding() == 0);
            assertEquals(snapshot.getReceivedAt(), fixture.workerSnapshot(id).getReceivedAt());
        }
    }

    @Test
    void adaptiveDispatchUsesRealLatencyAndQueuePressure() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(30), new AdmissionSettings(false, 0.90, 0.85, Duration.ofSeconds(9)))) {
            String fastId = "adaptive-fast";
            String slowId = "adaptive-slow";
            WorkerContext fastPool = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> context.setResult(Json.tree("fast")))), 1, 2);
            WorkerContext slowPool = new WorkerContext(new ExecutorRegistry(Map.of("orders", context -> {
                // Deliberately give this Handler a higher service time.
                TimeUnit.MILLISECONDS.sleep(500);
                context.setResult(Json.tree("slow"));
            })), 1, 2);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch occupied = new CountDownLatch(2);
            try (WorkerRuntime fast = fixture.worker(fastId, Map.of(), fastPool, Duration.ofMillis(100));
                 WorkerRuntime slow = fixture.worker(slowId, Map.of(), slowPool, Duration.ofMillis(100))) {
                fast.start();
                slow.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2);
                fixture.warmWorker(fastId, "SUCCESS");
                fixture.warmWorker(slowId, "SUCCESS");
                var fastMetrics = fixture.workerSnapshot(fastId).getMetrics();
                var slowMetrics = fixture.workerSnapshot(slowId).getMetrics();
                assertEquals(0, fastMetrics.getFailureCount());
                assertEquals(0, slowMetrics.getFailureCount());
                assertTrue(fastMetrics.getEwmaLatencyMillis() < slowMetrics.getEwmaLatencyMillis());
                assertTrue(slowMetrics.getEwmaLatencyMillis() < 1500,
                        "Measured latency penalty must fit below the extra queue penalty");

                String adaptive = fixture.trigger(options("ADAPTIVE", null, null, List.of()));
                fixture.assertSelection(adaptive, fastId);
                try {
                    Runnable hold = () -> {
                        occupied.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    };
                    fastPool.execute(hold);
                    slowPool.execute(hold);
                    assertTrue(occupied.await(3, TimeUnit.SECONDS));
                    fastPool.execute(() -> { });
                    await(() -> {
                        var fastView = fixture.workerSnapshot(fastId);
                        var slowView = fixture.workerSnapshot(slowId);
                        return fastView.getActiveCount() == 1 && fastView.getQueuedCount() == 1
                                && fastView.getAvailableQueueSlots() == 1 && slowView.getActiveCount() == 1
                                && slowView.getQueuedCount() == 0 && slowView.getAvailableQueueSlots() == 2;
                    });
                    // Both have the same utilization and pass capacity filtering. Only the queue makes the slow Worker win.
                    RunData run = fixture.triggers.fire(adaptive);
                    await(() -> "DISPATCHED".equals(task(fixture.store.getRun(run.getId())).getStatus()));
                    assertEquals(slowId, task(fixture.store.getRun(run.getId())).getWorkerId());
                    release.countDown();
                    fixture.assertSelection(fixture.completedRun(run, "SUCCESS"), slowId);
                } finally {
                    release.countDown();
                }
            }
        }
    }

    @Test
    void adaptiveDispatchUsesActualRecentFailures() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String failingId = "adaptive-a-failing";
            String healthyId = "adaptive-b-healthy";
            try (WorkerRuntime failing = fixture.worker(failingId, Map.of(), context -> {
                     throw new IllegalStateException("Expected business error for metric warmup");
                 }, Duration.ofMillis(100));
                 WorkerRuntime healthy = fixture.worker(healthyId, Map.of(),
                         context -> context.setResult(Json.tree(true)), Duration.ofMillis(100))) {
                failing.start();
                healthy.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2);
                fixture.warmWorker(failingId, "FAILED");
                fixture.warmWorker(healthyId, "SUCCESS");
                var failingMetrics = fixture.workerSnapshot(failingId).getMetrics();
                var healthyMetrics = fixture.workerSnapshot(healthyId).getMetrics();
                assertEquals(5, failingMetrics.getFailureCount());
                assertEquals(0, healthyMetrics.getFailureCount());
                assertTrue(healthyMetrics.getEwmaLatencyMillis() < 500,
                        "Successful warmup must be short enough to isolate the default error penalty");
                fixture.assertSelection(fixture.trigger(options("ADAPTIVE", null, null, List.of())), healthyId);
            }
        }
    }

    @Test
    void broadcastDispatchesToFixedWorkerSnapshotAndWaitsForEveryTarget() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger firstCalls = new AtomicInteger();
            AtomicInteger secondCalls = new AtomicInteger();
            AtomicInteger thirdCalls = new AtomicInteger();
            CountDownLatch releaseTasks = new CountDownLatch(1);
            String firstId = "broadcast-a-" + UUID.randomUUID();
            String secondId = "broadcast-b-" + UUID.randomUUID();
            String trigger;
            try (WorkerRuntime first = fixture.worker(firstId, Map.of(), context -> {
                     firstCalls.incrementAndGet();
                     assertTrue(releaseTasks.await(10, TimeUnit.SECONDS));
                     context.setResult(Json.tree("first"));
                 }, Duration.ofMillis(100));
                 WorkerRuntime second = fixture.worker(secondId, Map.of(), context -> {
                     secondCalls.incrementAndGet();
                     assertTrue(releaseTasks.await(10, TimeUnit.SECONDS));
                     context.setResult(Json.tree("second"));
                 }, Duration.ofMillis(100))) {
                first.start();
                second.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2);
                trigger = fixture.broadcastTrigger();
                RunData run = fixture.triggers.fire(trigger);
                await(() -> fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().size() == 2
                        && fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().stream()
                        .allMatch(task -> task.getStatus().equals("RUNNING")));

                try (WorkerRuntime third = fixture.worker("broadcast-c-" + UUID.randomUUID(), Map.of(), context -> {
                         thirdCalls.incrementAndGet();
                         context.setResult(Json.tree("third"));
                     }, Duration.ofMillis(100))) {
                    third.start();
                    await(() -> fixture.registry.onlineWorkers().size() == 3);
                    assertEquals(2, fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().size());
                    assertEquals(0, thirdCalls.get());
                    releaseTasks.countDown();
                    await(() -> fixture.store.getRun(run.getId()).getStatus().equals("SUCCESS"));
                    RunData completed = fixture.store.getRun(run.getId());
                    assertEquals(List.of(firstId, secondId), completed.getJobs().get(0).getTasks().stream()
                            .map(TaskData::getTargetWorkerId).toList());
                    assertEquals(List.of(firstId, secondId), completed.getJobs().get(0).getTasks().stream()
                            .map(TaskData::getWorkerId).toList());
                    assertEquals(1, firstCalls.get());
                    assertEquals(1, secondCalls.get());
                    assertEquals(2L, completed.getJobs().get(0).getTasks().stream()
                            .map(TaskData::getExecutionId).distinct().count());
                    for (TaskData task : completed.getJobs().get(0).getTasks()) {
                        assertEquals(1, task.getCurrentAttemptNo());
                        assertEquals("SUCCESS", fixture.jdbc.queryForObject(
                                "SELECT status FROM ast_task_attempts WHERE task_id=? AND attempt_no=1",
                                String.class, task.getId()));
                    }
                }
            }
        }
    }

    @Test
    void publishedRoutingSelectsRealWorkersAndKeepsOldRevision() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String a = "a-" + UUID.randomUUID();
            String b = "b-" + UUID.randomUUID();
            try (WorkerRuntime first = fixture.worker(a, Map.of("region", Set.of("east", "west")),
                    context -> context.setResult(Json.tree("first")), Duration.ofMillis(100));
                 WorkerRuntime second = fixture.worker(b, Map.of("region", Set.of("north")),
                         context -> context.setResult(Json.tree("second")), Duration.ofMillis(100))) {
                first.start();
                second.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2);
                String trigger = fixture.trigger(options("ROUND_ROBIN", null, null, List.of()));
                List<String> selected = new ArrayList<>();
                for (int i = 0; i < 6; i++) {
                    // Each turn compares the same eligible Workers after the previous execution has settled.
                    fixture.awaitIdleMembers(Set.of(a, b));
                    selected.add(fixture.completed(trigger, "SUCCESS").getWorkerId());
                }
                assertEquals(List.of(a, b, a, b, a, b), selected);

                String hash = fixture.trigger(options("CONSISTENT_HASH", "customer-42", null, List.of()));
                fixture.awaitIdleMembers(Set.of(a, b));
                String owner = fixture.completed(hash, "SUCCESS").getWorkerId();
                fixture.awaitIdleMembers(Set.of(a, b));
                assertEquals(owner, fixture.completed(hash, "SUCCESS").getWorkerId());
                Map<String, String> originalOwners = fixture.hashOwners(16, Set.of(a, b));
                String c = "c-" + UUID.randomUUID();
                try (WorkerRuntime third = fixture.worker(c, Map.of(), context -> context.setResult(Json.tree("third")),
                        Duration.ofMillis(100))) {
                    third.start();
                    await(() -> fixture.registry.onlineWorkers().size() == 3);
                    Map<String, String> addedOwners = fixture.hashOwners(16, Set.of(a, b, c));
                    for (Map.Entry<String, String> entry : originalOwners.entrySet()) {
                        if (!entry.getValue().equals(addedOwners.get(entry.getKey()))) {
                            assertEquals(c, addedOwners.get(entry.getKey()));
                        }
                    }
                }
                await(() -> fixture.registry.onlineWorkers().size() == 2);
                assertEquals(originalOwners, fixture.hashOwners(16, Set.of(a, b)), "Restored membership restores routing");

                String tagged = fixture.trigger(options("APPOINT", null, a, List.of(
                        new TagFilter("region", "equals", "east"),
                        new TagFilter("region", "not_equals", "north"),
                        new TagFilter("region", "regex", "as"))));
                RunData original = fixture.triggers.fire(tagged);
                await(() -> fixture.store.getRun(original.getId()).getStatus().equals("SUCCESS"));
                fixture.triggers.saveDraft(tagged, fixture.configuration(options("APPOINT", null, b, List.of())));
                assertEquals(2, fixture.triggers.publish(tagged));
                assertEquals(a, task(fixture.store.getRun(original.getId())).getWorkerId());
                assertEquals(1, fixture.store.getRun(original.getId()).getRevision());
                assertEquals(a, Json.read(fixture.store.getRun(original.getId()).getConfiguration(),
                        ExecutorConfiguration.class).getDispatch().getWorkerId());
                assertEquals(b, fixture.completed(tagged, "SUCCESS").getWorkerId());

                String mismatch = fixture.trigger(options("APPOINT", null, b,
                        List.of(new TagFilter("region", "equals", "east"))));
                TaskData failed = fixture.completed(mismatch, "FAILED");
                assertNull(failed.getWorkerId(), "Appoint cannot fall back to the eligible east Worker");
                assertNull(failed.getStartedTime());
            }
        }
    }

    @Test
    void realRoutingFiltersApplicationExecutorTagPresenceAndOfflineTarget() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String foreignId = UUID.randomUUID().toString();
            String wrongExecutorId = UUID.randomUUID().toString();
            String emptyTagId = UUID.randomUUID().toString();
            String targetId = UUID.randomUUID().toString();
            try (WorkerRuntime foreign = fixture.worker(foreignId, fixture.app + "-other", Map.of(),
                    new WorkerContext(new ExecutorRegistry(Map.of("orders", context -> fail("Wrong app executed"))), 1, 2),
                    Duration.ofMillis(100));
                 WorkerRuntime wrongExecutor = fixture.worker(wrongExecutorId, fixture.app, Map.of(),
                         new WorkerContext(new ExecutorRegistry(Map.of("other", context -> fail("Wrong executor called"))), 1, 2),
                         Duration.ofMillis(100));
                 WorkerRuntime emptyTag = fixture.worker(emptyTagId, Map.of("region", Set.of()),
                         context -> context.setResult(Json.tree(true)), Duration.ofMillis(100));
                 WorkerRuntime target = fixture.worker(targetId, Map.of("region", Set.of("east")),
                         context -> context.setResult(Json.tree(true)), Duration.ofMillis(100))) {
                foreign.start();
                wrongExecutor.start();
                emptyTag.start();
                target.start();
                await(() -> fixture.registry.onlineWorkers().size() == 4);
                assertNull(fixture.completed(fixture.trigger(options("APPOINT", null, foreignId, List.of())), "FAILED").getWorkerId());
                assertNull(fixture.completed(fixture.trigger(options("APPOINT", null, wrongExecutorId, List.of())), "FAILED").getWorkerId());
                assertEquals(targetId, fixture.completed(fixture.trigger(options("APPOINT", null, targetId,
                        List.of(new TagFilter("region", "exists", null)))), "SUCCESS").getWorkerId());
                assertNull(fixture.completed(fixture.trigger(options("APPOINT", null, targetId,
                        List.of(new TagFilter("region", "not_exists", null)))), "FAILED").getWorkerId());
                assertNull(fixture.completed(fixture.trigger(options("APPOINT", null, emptyTagId,
                        List.of(new TagFilter("region", "exists", null)))), "FAILED").getWorkerId());
                assertEquals(emptyTagId, fixture.completed(fixture.trigger(options("APPOINT", null, emptyTagId,
                        List.of(new TagFilter("region", "not_exists", null)))), "SUCCESS").getWorkerId());
                assertEquals(emptyTagId, fixture.completed(fixture.trigger(options("APPOINT", null, emptyTagId,
                        List.of(new TagFilter("absent", "not_exists", null)))), "SUCCESS").getWorkerId());
                target.close();
                await(() -> fixture.registry.connection(targetId).isEmpty());
                TaskData offline = fixture.completed(fixture.trigger(options("APPOINT", null, targetId, List.of())), "FAILED");
                assertNull(offline.getWorkerId(), "Offline appointed target must not fall back");
            }
        }
    }

    @Test
    void expiredRegisteredConnectionIsNotEligibleForDispatch() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofMillis(500))) {
            String id = UUID.randomUUID().toString();
            fixture.workers.add(id);
            try (RpcClient worker = client(fixture.server)) {
                worker.start();
                register(worker, fixture.app, id);
                await(() -> fixture.registry.connection(id).isEmpty());
                assertTrue(worker.connection().orElseThrow().isOpen(), "Receipt expiry is independent of open TCP connection");
                assertNull(fixture.completed(fixture.trigger(options("APPOINT", null, id, List.of())), "FAILED").getWorkerId());
            }
        }
    }

    @Test
    void disableDoesNotStopRunningTaskAndSurvivesRealReconnect() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String id = UUID.randomUUID().toString();
            CountDownLatch release = new CountDownLatch(1);
            String trigger = fixture.trigger(options("APPOINT", null, id, List.of()));
            try {
                try (WorkerRuntime worker = fixture.worker(id, Map.of(), context -> {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    context.setResult(Json.tree(42));
                }, Duration.ofMillis(100))) {
                    worker.start();
                    await(() -> fixture.registry.onlineWorkers().size() == 1);
                    RunData run = fixture.triggers.fire(trigger);
                    await(() -> fixture.store.getRun(run.getId()).getStatus().equals("RUNNING"));
                    fixture.registry.setEnabled(id, false);
                    Instant before = fixture.registry.onlineWorkers().get(0).getReceivedAt();
                    await(() -> fixture.registry.onlineWorkers().get(0).getReceivedAt().isAfter(before));
                    assertEquals(1, worker.registeredBrokerCount());
                    release.countDown();
                    await(() -> fixture.store.getRun(run.getId()).getStatus().equals("SUCCESS"));
                    assertEquals("42", task(fixture.store.getRun(run.getId())).getResult());
                    assertNull(fixture.completed(trigger, "FAILED").getWorkerId());
                }
                await(() -> fixture.registry.onlineWorkers().isEmpty());
                try (WorkerRuntime reconnected = fixture.worker(id, Map.of(), context -> fail("Disabled Worker executed"),
                        Duration.ofMillis(100))) {
                    reconnected.start();
                    await(() -> fixture.registry.onlineWorkers().size() == 1);
                    assertEquals(Map.of(id, false), fixture.registry.enabledWorkers(List.of(id)));
                    assertNull(fixture.completed(trigger, "FAILED").getWorkerId());
                }
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void staleCapacityCannotBypassLocalPoolAndDoesNotFallback() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String a = "a-" + UUID.randomUUID();
            String b = "b-" + UUID.randomUUID();
            AtomicInteger invocations = new AtomicInteger();
            AtomicInteger fallbackInvocations = new AtomicInteger();
            WorkerContext overloaded = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> invocations.incrementAndGet())), 1, 2);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch running = new CountDownLatch(1);
            try (FrameFaultProxy proxy = new FrameFaultProxy(fixture.server.address().getPort());
                 WorkerRuntime first = new WorkerRuntime(a, fixture.app, "localhost", 0, Map.of(), overloaded,
                         List.of(new InetSocketAddress("127.0.0.1", proxy.getPort())), Duration.ofMillis(100),
                         Duration.ofMillis(50), Duration.ofSeconds(3));
                 WorkerRuntime other = fixture.worker(b, Map.of(), context -> fallbackInvocations.incrementAndGet(),
                         Duration.ofMillis(100))) {
                proxy.setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT
                        && (frame.getPayload().path("activeCount").asInt() > 0
                        || frame.getPayload().path("queuedCount").asInt() > 0));
                first.start();
                other.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2);
                await(() -> fixture.workerSnapshot(a).getMetrics() != null);
                String trigger = fixture.trigger(options("APPOINT", null, a, List.of()));
                overloaded.execute(() -> {
                    running.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(running.await(3, TimeUnit.SECONDS));
                overloaded.execute(() -> {});
                overloaded.execute(() -> {});
                RunData run = fixture.triggers.fire(trigger);
                await(() -> task(fixture.store.getRun(run.getId())).getDelayCount() > 0);
                TaskData delayed = task(fixture.store.getRun(run.getId()));
                assertEquals(0, delayed.getRetryCount());
                assertEquals(1, delayed.getCurrentAttemptNo());
                var attempts = new TaskAttemptRepository(fixture.database.source());
                TaskAttempt rejected = attempts.find(delayed.getId(), 1).orElseThrow();
                assertEquals(a, rejected.getWorkerId());
                assertNull(rejected.getStartedTime());
                assertEquals("REJECTED_BEFORE_START", rejected.getErrorCode());
                assertTrue(rejected.getErrorMessage().contains("queue is full"), rejected.getErrorMessage());
                assertEquals(0, invocations.get(), "Rejected Attempt must not invoke the executor");
                assertEquals(0, fallbackInvocations.get(), "APPOINT must retain its original target during overload");
                await(() -> fixture.admissionMetrics.snapshot().get("admission_delayed") >= 1);
                var blockedMetrics = fixture.admissionMetrics.snapshot();
                assertEquals(1L, blockedMetrics.get("admission_admitted"));
                assertEquals(1L, blockedMetrics.get("worker_capacity_rejection"));
                assertEquals(0L, blockedMetrics.get("retry_due_to_business_failure"));
                assertEquals(0L, blockedMetrics.get("admission_rejected"));
                proxy.setDropPredicate(frame -> false);
                release.countDown();
                TaskData completed = fixture.completedRun(run, "SUCCESS");
                assertEquals(a, completed.getWorkerId());
                assertEquals(delayed.getExecutionId(), completed.getExecutionId());
                assertEquals(2, completed.getCurrentAttemptNo());
                assertEquals(0, completed.getRetryCount());
                assertEquals(1, invocations.get());
                assertEquals(0, fallbackInvocations.get());
                assertEquals(2L, fixture.admissionMetrics.snapshot().get("admission_admitted"));
                assertEquals(0, fixture.store.delayedTaskCount());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void twoBrokersUseTheirOwnApproximateCapacityView() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String id = UUID.randomUUID().toString();
            fixture.workers.add(id);
            String secondId = "m5-second-" + UUID.randomUUID();
            try (var session = new dev.asteria.storage.JdbcBucketStore(fixture.database.source())
                         .openSession(secondId, secondId);
                 WorkerRegistry second = new WorkerRegistry(secondId,
                         new JdbcRegistrationStore(fixture.database.source(), session),
                    Clock.systemUTC(), Duration.ofSeconds(30), Duration.ofMillis(100));
                 RpcServer server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), second)) {
                server.start();
                try (RpcClient firstClient = client(fixture.server); RpcClient secondClient = client(server)) {
                    firstClient.start();
                    secondClient.start();
                    register(firstClient, fixture.app, id);
                    register(secondClient, fixture.app, id);
                    assertTrue(((HeartbeatAck) firstClient.connection().orElseThrow().request(MessageType.HEARTBEAT,
                            new Heartbeat(id, 1, 2, 0, Instant.now()), Duration.ofSeconds(3)).get().getPayload()).isAccepted());
                    assertTrue(((HeartbeatAck) secondClient.connection().orElseThrow().request(MessageType.HEARTBEAT,
                            new Heartbeat(id, 0, 0, 2, Instant.now()), Duration.ofSeconds(3)).get().getPayload()).isAccepted());
                    ExecutorConfiguration config = fixture.configuration(options("APPOINT", null, id, List.of()));
                    assertTrue(new WorkerSelectionService(fixture.registry).select(config).isEmpty());
                    assertEquals(id, new WorkerSelectionService(second).select(config).orElseThrow()
                            .getRegistration().getWorkerId());
                    assertEquals(2, fixture.registry.onlineWorkers().get(0).getQueuedCount());
                    assertEquals(0, second.onlineWorkers().get(0).getQueuedCount());
                    fixture.registry.setEnabled(id, false);
                    assertTrue(new WorkerSelectionService(second).select(config).isEmpty());
                    second.setEnabled(id, true);
                    assertEquals(id, new WorkerSelectionService(second).select(config).orElseThrow()
                            .getRegistration().getWorkerId());
                    ExecutorConfiguration random = fixture.configuration(DispatchOptions.random());
                    fixture.registry.setEnabled(id, false);
                    assertTrue(new WorkerSelectionService(second).select(random).isEmpty());
                    assertTrue(new WorkerSelectionService(fixture.registry).select(random).isEmpty());
                }
            }
        }
    }

    private static RpcClient client(RpcServer server) {
        return new RpcClient(server.address(), (connection, request) -> CompletableFuture.failedFuture(
                new IllegalArgumentException("No business dispatch in capacity-view test")), Duration.ofMillis(50));
    }

    private static void register(RpcClient client, String app, String id) throws Exception {
        await(() -> client.connection().isPresent());
        assertTrue(((RegisterAck) client.connection().orElseThrow().request(MessageType.REGISTER,
                new Register(id, app, "localhost", 0, Set.of("orders"), Map.of(), 1, 2),
                Duration.ofSeconds(3)).get().getPayload()).isAccepted());
    }

    private static DispatchOptions options(String type, String key, String worker, List<TagFilter> filters) {
        return new DispatchOptions(type, key, worker, filters);
    }

    private static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(condition.getAsBoolean(), "Condition did not become true before deadline");
    }

    private static final class Fixture implements AutoCloseable {
        private final IsolatedDatabase database = new IsolatedDatabase("p4_m2_routing_");
        private final dev.asteria.storage.TestBrokerResources broker;
        private final String app = "m5-" + UUID.randomUUID();
        private final List<String> workers = new ArrayList<>();
        private final List<String> triggersCreated = new ArrayList<>();
        private final Set<String> applications = new java.util.HashSet<>();
        private final JdbcTemplate jdbc;
        private final JdbcRegistrationStore registration;
        private final JdbcTaskStore store;
        private final WorkerRegistry registry;
        private final TaskService tasks;
        private final AdmissionMetrics admissionMetrics = new AdmissionMetrics();
        private final TriggerService triggers;
        private final RpcServer server;

        private Fixture() {
            this(Duration.ofSeconds(30));
        }

        private Fixture(Duration livenessTimeout) {
            this(livenessTimeout, AdmissionSettings.defaults());
        }

        private Fixture(Duration livenessTimeout, AdmissionSettings admission) {
            this(livenessTimeout, admission, Duration.ofSeconds(3), true);
        }

        private Fixture(Duration livenessTimeout, AdmissionSettings admission, Duration requestTimeout,
                        boolean startMaintenance) {
            var source = database.source();
            jdbc = new JdbcTemplate(source);
            broker = new dev.asteria.storage.TestBrokerResources(source, "test-broker", List.of("test-broker"));
            registration = new JdbcRegistrationStore(source, broker.getSession());
            store = broker.newTaskStore();
            registry = new WorkerRegistry("test-broker", registration, Clock.systemUTC(),
                    livenessTimeout, Duration.ofMillis(50));
            tasks = new TaskService(store, registry, Clock.systemUTC(), requestTimeout, Duration.ofSeconds(30),
                    AdaptiveSettings.defaults(), admission, new DelaySettings(Duration.ofSeconds(1), Duration.ofSeconds(1),
                    Duration.ofMillis(100), 64), admissionMetrics);
            triggers = new TriggerService(store, tasks, Clock.systemUTC());
            server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), tasks);
            server.start();
            if (startMaintenance) {
                tasks.start();
            }
        }

        private ExecutorConfiguration configuration(DispatchOptions dispatch) {
            return new ExecutorConfiguration(app, "orders", Json.tree(Map.of()), dispatch);
        }

        private String trigger(DispatchOptions dispatch) {
            return trigger(configuration(dispatch));
        }

        private String trigger(ExecutorConfiguration configuration) {
            String id = triggers.create("m5").getId();
            triggersCreated.add(id);
            triggers.saveDraft(id, configuration);
            triggers.publish(id);
            triggers.setEnabled(id, true);
            return id;
        }

        private String broadcastTrigger() {
            String id = triggers.create("m8-broadcast").getId();
            triggersCreated.add(id);
            ExecutorConfiguration configuration = new ExecutorConfiguration(app, "orders", Json.tree(Map.of()),
                    DispatchOptions.random(), null, null, 0L, "BROADCAST");
            triggers.saveDraft(id, configuration);
            triggers.publish(id);
            triggers.setEnabled(id, true);
            return id;
        }

        private TaskData completed(String trigger, String status) throws Exception {
            return completedRun(triggers.fire(trigger), status);
        }

        private TaskData completedRun(RunData run, String status) throws Exception {
            await(() -> store.getRun(run.getId()).getStatus().equals(status));
            RunData saved = store.getRun(run.getId());
            assertEquals(status, saved.getJobs().get(0).getStatus());
            assertEquals("FAILED".equals(status) ? "DEAD" : status, task(saved).getStatus());
            return task(saved);
        }

        private WorkerRegistry.RegisteredWorker workerSnapshot(String id) {
            return registry.onlineWorkers().stream()
                    .filter(worker -> worker.getRegistration().getWorkerId().equals(id))
                    .findFirst().orElseThrow();
        }

        private void warmWorker(String id, String status) throws Exception {
            String trigger = trigger(options("APPOINT", null, id, List.of()));
            for (int sample = 0; sample < 5; sample++) {
                assertEquals(id, completed(trigger, status).getWorkerId());
                await(() -> workerSnapshot(id).getActiveCount() == 0);
            }
            await(() -> {
                var metrics = workerSnapshot(id).getMetrics();
                return metrics != null && metrics.getSampleCount() == 5;
            });
        }

        private void assertSelection(String trigger, String expectedWorker) throws Exception {
            assertSelection(completed(trigger, "SUCCESS"), expectedWorker);
        }

        private void assertSelection(TaskData selected, String expectedWorker) {
            assertEquals(expectedWorker, selected.getWorkerId());
            var attempts = new TaskAttemptRepository(database.source()).listByTask(selected.getId());
            assertEquals(1, attempts.size());
            assertEquals(expectedWorker, attempts.get(0).getWorkerId());
            assertEquals("SUCCESS", attempts.get(0).getStatus().name());
        }

        private List<TaskAttempt> attempts(TaskData task) {
            return new TaskAttemptRepository(database.source()).listByTask(task.getId());
        }

        private WorkerRuntime worker(String id, Map<String, Set<String>> tags, TaskExecutor executor, Duration heartbeat) {
            return worker(id, tags, new WorkerContext(new ExecutorRegistry(Map.of("orders", executor)), 1, 2), heartbeat);
        }

        private WorkerRuntime worker(String id, Map<String, Set<String>> tags, WorkerContext context, Duration heartbeat) {
            return worker(id, app, tags, context, heartbeat);
        }

        private WorkerRuntime worker(String id, String application, Map<String, Set<String>> tags,
                                     WorkerContext context, Duration heartbeat) {
            if (!workers.contains(id)) {
                workers.add(id);
            }
            applications.add(application);
            return new WorkerRuntime(id, application, "localhost", 0, tags, context, List.of(server.address()), heartbeat,
                    Duration.ofMillis(50), Duration.ofSeconds(3));
        }

        private void awaitIdleMembers(Set<String> expected) throws Exception {
            // Online membership alone does not imply the same admission candidates.
            Instant previousRunSettled = Instant.now();
            await(() -> {
                var online = registry.onlineWorkers();
                return online.size() == expected.size() && online.stream().allMatch(worker ->
                        expected.contains(worker.getRegistration().getWorkerId())
                                && worker.getReceivedAt().isAfter(previousRunSettled)
                                && worker.getActiveCount() == 0 && worker.getQueuedCount() == 0);
            });
        }

        private Map<String, String> hashOwners(int count, Set<String> expected) throws Exception {
            Map<String, String> owners = new HashMap<>();
            for (int index = 0; index < count; index++) {
                awaitIdleMembers(expected);
                String key = "membership-" + index;
                owners.put(key, completed(trigger(options("CONSISTENT_HASH", key, null, List.of())), "SUCCESS").getWorkerId());
            }
            return owners;
        }

        @Override
        public void close() throws Exception {
            AcceptanceCleanup.closeAll(List.of(tasks, server, registry, broker, database));
        }

    }
}
