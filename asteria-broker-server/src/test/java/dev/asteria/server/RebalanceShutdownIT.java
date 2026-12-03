package dev.asteria.server;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.broker.cluster.BucketLeaseManager;
import dev.asteria.storage.*;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.junit.jupiter.api.Assertions.*;

class RebalanceShutdownIT {
    @Test
    void blockedCoordinatorCannotReleaseIdentityAfterShutdownTimeout() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url);
        String name = "p4shutdown_" + UUID.randomUUID().toString().replace("-", "");
        var admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        BlockingSource source = null;
        BrokerSession session = null;
        RebalanceController controller = null;
        BucketLeaseManager manager = null;
        try {
            var raw = new DriverManagerDataSource(url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + name), user, password);
            Flyway.configure().dataSource(raw).load().migrate();
            source = new BlockingSource(raw);
            var buckets = new JdbcBucketStore(source);
            buckets.initialize(64, List.of("a"));
            session = buckets.openSession("a", "http://a");
            var store = new JdbcRebalanceStore(source);
            store.setReady(session, true);
            manager = new BucketLeaseManager(new JdbcBucketOwnershipRepository(source), session, Duration.ofSeconds(10), 8);
            var properties = new BrokerProperties("a", "localhost", 0, Duration.ofSeconds(1));
            controller = new RebalanceController(store, buckets, session, manager, new BucketActivity(), properties,
                    new RebalanceMigrationPolicy());
            source.armed.set(true);
            controller.start(() -> true, () -> true);
            assertTrue(source.entered.await(10, TimeUnit.SECONDS));
            JdbcTemplate jdbc = new JdbcTemplate(raw);
            jdbc.update("UPDATE ast_brokers SET heartbeat_at_ms=0 WHERE id='a'");
            buckets.heartbeat(session);
            assertTrue(jdbc.queryForObject("SELECT heartbeat_at_ms FROM ast_brokers WHERE id='a'", Long.class) > 0);
            RebalanceController blocked = controller;
            var executor = Executors.newSingleThreadExecutor();
            try {
                var stop = executor.submit(blocked::close);
                var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> stop.get(20, TimeUnit.SECONDS));
                assertInstanceOf(IllegalStateException.class, failure.getCause());
                BrokerSession held = session;
                assertThrows(IllegalStateException.class, held::close);
                assertTrue(held.isValid());
                assertThrows(IllegalStateException.class, () -> buckets.openSession("a", "http://duplicate"));
            } finally {
                source.release.countDown();
                executor.shutdownNow();
            }
            controller.close();
            controller = null;
            session.close();
            session = null;
            try (var replacement = buckets.openSession("a", "http://replacement")) {
                assertTrue(replacement.isValid());
            }
        } finally {
            if (source != null) source.release.countDown();
            if (controller != null) controller.close();
            if (manager != null) manager.close();
            if (session != null) session.close();
            admin.execute("DROP DATABASE " + name);
        }
    }

    private static final class BlockingSource extends DelegatingDataSource {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private BlockingSource(javax.sql.DataSource target) { super(target); }

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = super.getConnection();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        try {
                            if ("createStatement".equals(method.getName()) && (args == null || args.length == 0)) {
                                var statement = (java.sql.Statement) method.invoke(connection, args);
                                return Proxy.newProxyInstance(java.sql.Statement.class.getClassLoader(),
                                        new Class<?>[]{java.sql.Statement.class}, (ignored, call, parameters) -> {
                                            try {
                                                if ("executeQuery".equals(call.getName()) && parameters != null
                                                        && parameters.length > 0 && parameters[0] instanceof String sql
                                                        && sql.equals("SELECT * FROM ast_rebalance_control WHERE id=1 FOR UPDATE")
                                                        && armed.compareAndSet(true, false)) {
                                                    awaitRelease();
                                                }
                                                return call.invoke(statement, parameters);
                                            } catch (InvocationTargetException failure) {
                                                throw failure.getCause();
                                            }
                                        });
                            }
                            if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                                    && args[0] instanceof String sql && sql.equals("SELECT * FROM ast_rebalance_control WHERE id=1 FOR UPDATE")
                                    && armed.compareAndSet(true, false)) {
                                awaitRelease();
                            }
                            return method.invoke(connection, args);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }

        private void awaitRelease() {
            entered.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
