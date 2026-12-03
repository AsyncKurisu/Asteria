package dev.asteria.test;

import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.JdbcRegistrationStore;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.BrokerSession;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** Real MySQL and TCP lifecycle integration, deliberately not the M11 five-JVM E2E. */
class WorkerLifecycleIT {
    @Test
    void twoBrokersPersistOneWorkerAndRecoverRegistrationAfterRestart() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "integration requires ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        String schema = "p4_worker_" + UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema);
        String isolated = url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema);
        DriverManagerDataSource source = new DriverManagerDataSource(isolated, user, password);
        Flyway.configure().dataSource(source).load().migrate();
        JdbcBucketStore buckets = new JdbcBucketStore(source);
        JdbcTemplate jdbc = new JdbcTemplate(source);
        String workerId = UUID.randomUUID().toString();
        String application = "lifecycle-" + workerId;
        String brokerA = "a-" + workerId;
        String brokerB = "b-" + workerId;
        CountDownLatch release = new CountDownLatch(1);
        try (BrokerSession sessionA = buckets.openSession(brokerA, "http://127.0.0.1:1");
             BrokerSession sessionB = buckets.openSession(brokerB, "http://127.0.0.1:2");
             WorkerRegistry registryA = registry(brokerA, new JdbcRegistrationStore(source, sessionA));
             WorkerRegistry registryB = registry(brokerB, new JdbcRegistrationStore(source, sessionB));
             RpcServer first = new RpcServer(new InetSocketAddress("127.0.0.1", 0), registryA);
             RpcServer second = new RpcServer(new InetSocketAddress("127.0.0.1", 0), registryB)) {
            first.start();
            second.start();
            InetSocketAddress restartAddress = first.address();
            TaskExecutor executor = context -> fail("M3 must never call a business executor");
            WorkerContext context = new WorkerContext(new ExecutorRegistry(Map.of("orders", executor)), 1, 2);
            try (WorkerRuntime worker = new WorkerRuntime(workerId, application, "localhost", 0,
                    Map.of("region", Set.of("east", "west")), context, List.of(first.address(), second.address()),
                    Duration.ofMillis(100), Duration.ofMillis(50), Duration.ofSeconds(2))) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 2
                        && registryA.onlineWorkers().size() == 1 && registryB.onlineWorkers().size() == 1);
                assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_applications WHERE name=?", Integer.class, application));
                assertEquals(2, online(jdbc, workerId));
                CountDownLatch active = new CountDownLatch(1);
                context.execute(() -> {
                    active.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(active.await(2, TimeUnit.SECONDS));
                context.execute(() -> {});
                await(() -> registryA.onlineWorkers().get(0).getQueuedCount() == 1
                        && registryB.onlineWorkers().get(0).getActiveCount() == 1);
                first.close();
                registryA.close();
                sessionA.close();
                await(() -> online(jdbc, workerId) == 1 && worker.registeredBrokerCount() == 1);
                try (BrokerSession restartedSession = buckets.openSession(brokerA, "http://127.0.0.1:1");
                     WorkerRegistry restartedRegistry = registry(brokerA, new JdbcRegistrationStore(source, restartedSession));
                     RpcServer restarted = new RpcServer(restartAddress, restartedRegistry)) {
                    restarted.start();
                    await(() -> worker.registeredBrokerCount() == 2 && online(jdbc, workerId) == 2);
                    await(() -> restartedRegistry.onlineWorkers().get(0).getQueuedCount() == 1);
                    release.countDown();
                    await(() -> restartedRegistry.onlineWorkers().get(0).getActiveCount() == 0);
                }
            }
            await(() -> online(jdbc, workerId) == 0);
        } finally {
            release.countDown();
            jdbc.update("DELETE FROM ast_worker_presence WHERE worker_id=?", workerId);
            jdbc.update("DELETE FROM ast_workers WHERE worker_id=?", workerId);
            jdbc.update("DELETE FROM ast_applications WHERE name=?", application);
            admin.execute("DROP DATABASE " + schema);
        }
    }

    private static WorkerRegistry registry(String broker, JdbcRegistrationStore store) {
        return new WorkerRegistry(broker, store, Clock.systemUTC(), Duration.ofSeconds(5), Duration.ofMillis(50));
    }

    private static int online(JdbcTemplate jdbc, String worker) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM ast_worker_presence WHERE worker_id=? AND online=TRUE",
                Integer.class, worker);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(condition.getAsBoolean(), "Lifecycle condition did not complete in time");
    }
}
