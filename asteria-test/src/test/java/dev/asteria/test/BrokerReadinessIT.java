package dev.asteria.test;

import dev.asteria.broker.task.TaskService;
import dev.asteria.broker.task.RecoveryScanner;
import dev.asteria.broker.cluster.BucketLeaseManager;
import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.trigger.ScheduleService;
import dev.asteria.broker.trigger.TriggerService;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.common.json.Json;
import dev.asteria.remote.RpcServer;
import dev.asteria.server.BrokerProperties;
import dev.asteria.server.BrokerRuntime;
import dev.asteria.storage.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

/** Real MySQL recovery and TCP binding, with a latch at the recovery JDBC boundary. */
class BrokerReadinessIT {
    @Test
    void shutdownWaitsForClusterDatabaseWork() throws Exception {
        shutdownWaitsFor("broker-cluster");
    }

    @Test
    void shutdownWaitsForTaskMaintenanceDatabaseWork() throws Exception {
        shutdownWaitsFor("task-maintenance");
    }

    @Test
    void shutdownWaitsForScheduleDatabaseWork() throws Exception {
        shutdownWaitsFor("schedule-scan");
    }

    @Test
    void shutdownWaitsForDispatchDatabaseWorkAfterGracefulTimeout() throws Exception {
        try (Fixture fixture = new Fixture(0)) {
            fixture.source.release.countDown();
            fixture.runtime.start();
            fixture.awaitTriggerAdmission();
            fixture.source.pausedThreadPrefix = "task-dispatch";
            fixture.triggers.fire(fixture.trigger);
            assertTrue(fixture.source.maintenanceEntered.await(5, TimeUnit.SECONDS));
            CompletableFuture<Void> close = CompletableFuture.runAsync(fixture.tasks::close);
            try {
                assertThrows(TimeoutException.class, () -> close.get(3300, TimeUnit.MILLISECONDS));
            } finally {
                fixture.source.maintenanceRelease.countDown();
                close.get(10, TimeUnit.SECONDS);
            }
        }
    }

    private void shutdownWaitsFor(String threadPrefix) throws Exception {
        try (Fixture fixture = new Fixture(0)) {
            fixture.source.release.countDown();
            fixture.source.pausedThreadPrefix = threadPrefix;
            fixture.runtime.start();
            assertTrue(fixture.source.maintenanceEntered.await(5, TimeUnit.SECONDS));
            CompletableFuture<Void> stop = CompletableFuture.runAsync(fixture.runtime::stop);
            try {
                long observationMillis = switch (threadPrefix) {
                    case "schedule-scan" -> 5300;
                    default -> 300;
                };
                assertThrows(TimeoutException.class, () -> stop.get(observationMillis, TimeUnit.MILLISECONDS),
                        "shutdown returned while database maintenance was still in progress");
                assertFalse(fixture.runtime.isReady());
                assertTrue(fixture.broker.getSession().isValid());
            } finally {
                fixture.source.maintenanceRelease.countDown();
                stop.get(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void blockedBucketRecoveryDoesNotPreventBrokerReadiness() throws Exception {
        try (Fixture fixture = new Fixture(0)) {
            assertFalse(fixture.runtime.isReady());
            CompletableFuture<Void> start = CompletableFuture.runAsync(fixture.runtime::start);
            try {
                start.get(10, TimeUnit.SECONDS);
                assertTrue(fixture.source.entered.await(10, TimeUnit.SECONDS));
                assertTrue(fixture.runtime.isReady());
                assertTrue(fixture.runtime.isRunning());
                assertTrue(fixture.rpc.address().getPort() > 0);
            } finally {
                fixture.source.release.countDown();
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (!"UNKNOWN".equals(fixture.jdbc.queryForObject(
                    "SELECT status FROM ast_tasks WHERE id=?", String.class, fixture.recoveryTask))
                    && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals("UNKNOWN", fixture.jdbc.queryForObject(
                    "SELECT status FROM ast_tasks WHERE id=?", String.class, fixture.recoveryTask));
            fixture.runtime.stop();
            assertFalse(fixture.runtime.isReady());
        }
    }

    @Test
    void rpcBindFailureNeverPublishesReadyAndClosesStartedResources() throws Exception {
        try (ServerSocket occupied = new ServerSocket(0); Fixture fixture = new Fixture(occupied.getLocalPort())) {
            fixture.source.release.countDown();
            assertThrows(IllegalStateException.class, fixture.runtime::start);
            assertFalse(fixture.runtime.isReady());
            assertFalse(fixture.runtime.isRunning());
            assertThrows(IllegalStateException.class, () -> fixture.triggers.fire(fixture.trigger));
            assertEquals(1, fixture.runs());
            assertTrue(fixture.broker.getSession().isValid(), "identity remains owned until bean destruction");
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final RecoveryGateSource source;
        private final JdbcTemplate admin;
        private final String schema;
        private final String brokerId = "readiness-" + java.util.UUID.randomUUID();
        private final JdbcTemplate jdbc;
        private final TestBrokerResources broker;
        private final WorkerRegistry registry;
        private final TaskService tasks;
        private final RpcServer rpc;
        private final TriggerService triggers;
        private final JdbcTaskStore store;
        private final BrokerRuntime runtime;
        private final String trigger;
        private final String recoveryTask;

        private Fixture(int port) {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url);
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            schema = "p4_readiness_" + java.util.UUID.randomUUID().toString().replace("-", "");
            admin.execute("CREATE DATABASE " + schema);
            String isolated = url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema);
            DataSource database = new DriverManagerDataSource(isolated, user, password);
            Flyway.configure().dataSource(database).load().migrate();
            jdbc = new JdbcTemplate(database);
            source = new RecoveryGateSource(database);
            JdbcBucketStore buckets = new JdbcBucketStore(source);
            broker = new TestBrokerResources(source, brokerId, java.util.List.of(brokerId));
            JdbcTaskStore setupStore = broker.newTaskStore();
            BucketLeaseManager manager = new BucketLeaseManager(new JdbcBucketOwnershipRepository(source),
                    // Prepare all 64 local grants within this fixture's unchanged admission deadline.
                    broker.getSession(), Duration.ofSeconds(1), 8);
            store = new JdbcTaskStore(source, broker.getSession(), manager, Duration.ofSeconds(30));
            registry = new WorkerRegistry(brokerId, new JdbcRegistrationStore(source, broker.getSession()), Clock.systemUTC(),
                    Duration.ofSeconds(30), Duration.ofSeconds(1));
            tasks = new TaskService(store, registry, Clock.systemUTC(), Duration.ofSeconds(1));
            ScheduleService schedules = new ScheduleService(store, tasks, Clock.systemUTC());
            triggers = new TriggerService(store, tasks, Clock.systemUTC());
            TriggerService setupTriggers = new TriggerService(setupStore, tasks, Clock.systemUTC());
            trigger = setupTriggers.create("readiness").getId();
            setupTriggers.saveDraft(trigger, new ExecutorConfiguration("readiness", "execute", Json.tree("input")));
            setupTriggers.publish(trigger);
            setupTriggers.setEnabled(trigger, true);
            RunData oldRun = setupStore.createRun(trigger, java.time.Instant.now(), tasks::broadcastTargets);
            recoveryTask = oldRun.getJobs().get(0).getTasks().get(0).getId();
            dev.asteria.storage.TaskTransitionResult assigned = setupStore.applyTaskEvent(
                    dev.asteria.storage.TaskEvent.local(dev.asteria.storage.TaskEvent.Type.PREPARE_DISPATCH,
                            oldRun.getJobs().get(0).getTasks().get(0), "old-worker", java.time.Instant.now(), null)
                            .withScope(broker.getAuthorization().currentScope(oldRun.getBucketId()).orElseThrow()));
            assertTrue(assigned.isApplied());
            setupStore.applyTaskEvent(dev.asteria.storage.TaskEvent.local(
                    dev.asteria.storage.TaskEvent.Type.DISPATCH_ACK, assigned.getTask(),
                    "old-worker", java.time.Instant.now(), null)
                    .withScope(broker.getAuthorization().currentScope(oldRun.getBucketId()).orElseThrow()));
            rpc = new RpcServer(new InetSocketAddress("127.0.0.1", port), tasks);
            runtime = new BrokerRuntime(new BrokerProperties(brokerId, "127.0.0.1", port, Duration.ofSeconds(1)),
                    broker.getSession(), buckets, store, tasks, schedules, rpc, "http://127.0.0.1:8081",
                    new RecoveryScanner(store, tasks.activity(), Duration.ofMillis(500), 100), manager);
        }

        private int runs() {
            return jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?", Integer.class, trigger);
        }

        private void awaitTriggerAdmission() throws Exception {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            int bucket = new JdbcBucketStore(source).bucketFor(trigger);
            while (System.nanoTime() < deadline) {
                try {
                    store.admissionScope(bucket);
                    return;
                } catch (BucketOwnershipException pending) {
                    Thread.sleep(20);
                }
            }
            int admitted = 0;
            for (int id = 0; id < 64; id++) {
                try {
                    store.admissionScope(id);
                    admitted++;
                } catch (BucketOwnershipException pending) {
                    // Diagnostic only: report pending local grants without changing the deadline.
                }
            }
            fail("Trigger Bucket " + bucket + " was not admitted; admitted=" + admitted
                    + "/64, persisted=" + jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", bucket));
        }

        @Override
        public void close() {
            source.release.countDown();
            source.maintenanceRelease.countDown();
            try {
                runtime.stop();
            } finally {
                try {
                    registry.close();
                } finally {
                    try {
                        broker.close();
                    } finally {
                        admin.execute("DROP DATABASE " + schema);
                    }
                }
            }
        }
    }

    /** The JDBC operation still executes against MySQL after releasing the latch. */
    private static final class RecoveryGateSource extends DelegatingDataSource {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch maintenanceEntered = new CountDownLatch(1);
        private final CountDownLatch maintenanceRelease = new CountDownLatch(1);
        private volatile String pausedThreadPrefix;

        private RecoveryGateSource(DataSource target) {
            super(target);
        }

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = super.getConnection();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class}, (proxy, method, arguments) -> {
                        if (method.getName().equals("prepareStatement") && pausedThreadPrefix != null
                                && arguments[0] instanceof String pausedSql
                                && !pausedSql.startsWith("SELECT IS_USED_LOCK")
                                && Thread.currentThread().getName().startsWith(pausedThreadPrefix)) {
                            maintenanceEntered.countDown();
                            boolean interrupted = false;
                            try {
                                while (maintenanceRelease.getCount() != 0) {
                                    try {
                                        if (!maintenanceRelease.await(10, TimeUnit.SECONDS)) {
                                            throw new SQLException("Maintenance gate was not released");
                                        }
                                    } catch (InterruptedException expected) {
                                        interrupted = true;
                                    }
                                }
                            } finally {
                                if (interrupted) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                        }
                        if (method.getName().equals("prepareStatement") && arguments[0] instanceof String sql
                                && Thread.currentThread().getName().startsWith("bucket-control")
                                && sql.startsWith("SELECT id FROM ast_occurrences WHERE bucket_id=")) {
                            entered.countDown();
                            if (!release.await(10, TimeUnit.SECONDS)) {
                                throw new SQLException("Recovery gate was not released");
                            }
                        }
                        try {
                            return method.invoke(connection, arguments);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }
}
