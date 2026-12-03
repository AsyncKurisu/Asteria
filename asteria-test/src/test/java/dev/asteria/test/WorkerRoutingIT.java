package dev.asteria.test;

import dev.asteria.broker.task.TaskService;
import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.trigger.TriggerService;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.broker.worker.selection.DispatchOptions;
import dev.asteria.broker.worker.selection.TagFilter;
import dev.asteria.broker.worker.selection.WorkerSelectionService;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.Heartbeat;
import dev.asteria.protocol.payload.HeartbeatAck;
import dev.asteria.protocol.payload.Register;
import dev.asteria.protocol.payload.RegisterAck;
import dev.asteria.remote.RpcClient;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.JdbcRegistrationStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskData;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.TaskExecutor;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRoutingIT {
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
                    selected.add(fixture.completed(trigger, "SUCCESS").getWorkerId());
                }
                assertEquals(List.of(a, b, a, b, a, b), selected);

                String hash = fixture.trigger(options("CONSISTENT_HASH", "customer-42", null, List.of()));
                String owner = fixture.completed(hash, "SUCCESS").getWorkerId();
                assertEquals(owner, fixture.completed(hash, "SUCCESS").getWorkerId());
                Map<String, String> originalOwners = fixture.hashOwners(16);
                String c = "c-" + UUID.randomUUID();
                try (WorkerRuntime third = fixture.worker(c, Map.of(), context -> context.setResult(Json.tree("third")),
                        Duration.ofMillis(100))) {
                    third.start();
                    await(() -> fixture.registry.onlineWorkers().size() == 3);
                    Map<String, String> addedOwners = fixture.hashOwners(16);
                    for (Map.Entry<String, String> entry : originalOwners.entrySet()) {
                        if (!entry.getValue().equals(addedOwners.get(entry.getKey()))) {
                            assertEquals(c, addedOwners.get(entry.getKey()));
                        }
                    }
                }
                await(() -> fixture.registry.onlineWorkers().size() == 2);
                assertEquals(originalOwners, fixture.hashOwners(16), "Restored membership restores routing");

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
            WorkerContext overloaded = new WorkerContext(new ExecutorRegistry(Map.of("orders",
                    context -> invocations.incrementAndGet())), 1, 2);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch running = new CountDownLatch(1);
            try (WorkerRuntime first = fixture.worker(a, Map.of(), overloaded, Duration.ofSeconds(2));
                 WorkerRuntime other = fixture.worker(b, Map.of(), context -> invocations.incrementAndGet(),
                         Duration.ofMillis(100))) {
                first.start();
                other.start();
                await(() -> fixture.registry.onlineWorkers().size() == 2);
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
                TaskData rejected = fixture.completed(fixture.trigger(options("APPOINT", null, a, List.of())), "FAILED");
                assertEquals(a, rejected.getWorkerId());
                assertNull(rejected.getStartedTime());
                assertTrue(rejected.getErrorMessage().contains("queue is full"), rejected.getErrorMessage());
                assertEquals(0, invocations.get(), "Neither rejected Worker nor fallback Worker may execute");
                release.countDown();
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
        private final TriggerService triggers;
        private final RpcServer server;

        private Fixture() {
            this(Duration.ofSeconds(30));
        }

        private Fixture(Duration livenessTimeout) {
            var source = database.source();
            jdbc = new JdbcTemplate(source);
            broker = new dev.asteria.storage.TestBrokerResources(source, "test-broker", List.of("test-broker"));
            registration = new JdbcRegistrationStore(source, broker.getSession());
            store = broker.newTaskStore();
            registry = new WorkerRegistry("test-broker", registration, Clock.systemUTC(),
                    livenessTimeout, Duration.ofMillis(50));
            tasks = new TaskService(store, registry, Clock.systemUTC(), Duration.ofSeconds(3));
            triggers = new TriggerService(store, tasks, Clock.systemUTC());
            server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), tasks);
            server.start();
            tasks.start();
        }

        private ExecutorConfiguration configuration(DispatchOptions dispatch) {
            return new ExecutorConfiguration(app, "orders", Json.tree(Map.of()), dispatch);
        }

        private String trigger(DispatchOptions dispatch) {
            String id = triggers.create("m5").getId();
            triggersCreated.add(id);
            triggers.saveDraft(id, configuration(dispatch));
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
            RunData run = triggers.fire(trigger);
            await(() -> store.getRun(run.getId()).getStatus().equals(status));
            RunData saved = store.getRun(run.getId());
            assertEquals(status, saved.getJobs().get(0).getStatus());
            assertEquals("FAILED".equals(status) ? "DEAD" : status, task(saved).getStatus());
            return task(saved);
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

        private Map<String, String> hashOwners(int count) throws Exception {
            Map<String, String> owners = new HashMap<>();
            for (int index = 0; index < count; index++) {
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
