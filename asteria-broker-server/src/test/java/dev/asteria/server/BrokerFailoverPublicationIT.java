package dev.asteria.server;

import dev.asteria.storage.BrokerIdentityLock;
import dev.asteria.storage.BrokerSession;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** Exercises identity loss after the readiness COMMIT, before its caller sees the return. */
class BrokerFailoverPublicationIT {
    @Test
    void runtimeRetainsIdentityWhenHeartbeatLaneOutlivesStopTimeout() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url);
        String schema = "p4_stop_" + UUID.randomUUID().toString().replace("-", "");
        String broker = "stop-" + UUID.randomUUID();
        var admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        var direct = new DriverManagerDataSource(url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema), user, password);
        var source = new HeartbeatBarrier(direct);
        ConfigurableApplicationContext context = null;
        var executor = Executors.newSingleThreadExecutor();
        try {
            var settings = new HashMap<String, Object>();
            settings.put("server.port", "0");
            settings.put("asteria.broker.id", broker);
            settings.put("asteria.broker.rpc-port", "0");
            settings.put("logging.level.root", "WARN");
            var application = new SpringApplication(BrokerApplication.class);
            application.setDefaultProperties(settings);
            application.addInitializers(candidate -> {
                candidate.getEnvironment().getPropertySources().addFirst(new MapPropertySource("blocked-heartbeat", settings));
                candidate.getBeanFactory().registerSingleton("dataSource", source);
            });
            context = application.run();
            var runtime = context.getBean(BrokerRuntime.class);
            var session = context.getBean(BrokerSession.class);
            var buckets = context.getBean(dev.asteria.storage.JdbcBucketStore.class);
            var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(
                    dev.asteria.broker.cluster.BucketLeaseManager.class);
            var recoveryWarnings = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
            recoveryWarnings.start();
            logger.addAppender(recoveryWarnings);
            try {
            source.armed.set(true);
            assertTrue(source.entered.await(10, TimeUnit.SECONDS));
            var stopping = executor.submit((Runnable) runtime::stop);
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> stopping.get(40, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertTrue(recoveryWarnings.list.stream().anyMatch(event -> event.getLevel() == ch.qos.logback.classic.Level.WARN
                            && event.getFormattedMessage().contains("recovery failed") && event.getThrowableProxy() != null
                            && event.getThrowableProxy().getClassName().equals("dev.asteria.storage.BrokerFencedException")),
                    "Stopping intentionally denies recovery while heartbeat is held");
            assertThrows(IllegalStateException.class, session::close);
            assertTrue(session.isValid());
            assertThrows(IllegalStateException.class, () -> buckets.openSession(broker, "http://duplicate"));
            source.release.countDown();
            runtime.stop();
            session.close();
            try (var replacement = buckets.openSession(broker, "http://replacement")) {
                assertTrue(replacement.isValid());
            }
            } finally {
                logger.detachAppender(recoveryWarnings);
                recoveryWarnings.stop();
            }
        } finally {
            source.release.countDown();
            executor.shutdownNow();
            if (context != null) context.close();
            admin.execute("DROP DATABASE " + schema);
        }
    }

    @Test
    void blockedSourceLaneDoesNotStopRuntimeHeartbeats() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url);
        String schema = "p4_lanes_" + UUID.randomUUID().toString().replace("-", "");
        String broker = "lanes-" + UUID.randomUUID();
        var admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        var direct = new DriverManagerDataSource(url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema), user, password);
        var jdbc = new JdbcTemplate(direct);
        var source = new SourceBarrier(direct);
        ConfigurableApplicationContext context = null;
        try {
            var settings = new HashMap<String, Object>();
            settings.put("server.port", "0");
            settings.put("asteria.broker.id", broker);
            settings.put("asteria.broker.rpc-port", "0");
            settings.put("asteria.broker.rebalance-migration-interval", "50ms");
            settings.put("logging.level.root", "WARN");
            var application = new SpringApplication(BrokerApplication.class);
            application.setDefaultProperties(settings);
            application.addInitializers(candidate -> {
                candidate.getEnvironment().getPropertySources().addFirst(new MapPropertySource("source-lane", settings));
                candidate.getBeanFactory().registerSingleton("dataSource", source);
            });
            context = application.run();
            assertTrue(source.entered.await(10, TimeUnit.SECONDS));
            jdbc.update("UPDATE ast_brokers SET heartbeat_at_ms=0 WHERE id=?", broker);
            long deadline = System.nanoTime() + java.time.Duration.ofSeconds(8).toNanos();
            while (System.nanoTime() < deadline && jdbc.queryForObject(
                    "SELECT heartbeat_at_ms FROM ast_brokers WHERE id=?", Long.class, broker) == 0) {
                java.util.concurrent.locks.LockSupport.parkNanos(java.time.Duration.ofMillis(20).toNanos());
            }
            assertTrue(jdbc.queryForObject("SELECT heartbeat_at_ms FROM ast_brokers WHERE id=?", Long.class, broker) > 0);
        } finally {
            source.release.countDown();
            if (context != null) context.close();
            admin.execute("DROP DATABASE " + schema);
        }
    }

    @Test
    void identityLossDuringReadinessPublicationCannotLeaveCandidateEnabled() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url, "real MySQL URL required");
        assertNotNull(user, "real MySQL user required");
        String schema = "p4_publish_" + UUID.randomUUID().toString().replace("-", "");
        String broker = "publish-" + UUID.randomUUID();
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        String isolatedUrl = url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema);
        DriverManagerDataSource direct = new DriverManagerDataSource(isolatedUrl, user, password);
        JdbcTemplate jdbc = new JdbcTemplate(direct);
        PublicationBarrier source = new PublicationBarrier(direct);
        AtomicReference<ConfigurableApplicationContext> contextReference = new AtomicReference<>();
        var publisher = Executors.newSingleThreadExecutor();
        try {
            var settings = new HashMap<String, Object>();
            settings.put("server.port", "0");
            settings.put("asteria.broker.id", broker);
            settings.put("asteria.broker.rpc-port", "0");
            settings.put("asteria.broker.initial-broker-ids", broker);
            settings.put("logging.level.root", "WARN");
            settings.put("logging.level.org.springframework", "WARN");
            SpringApplication application = new SpringApplication(BrokerApplication.class);
            application.setDefaultProperties(settings);
            application.addInitializers(context -> {
                contextReference.set(context);
                context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("publication-race", settings));
                context.getBeanFactory().registerSingleton("dataSource", source);
            });
            var startup = publisher.submit(() -> {
                return application.run();
            });
            assertTrue(source.committed.await(45, TimeUnit.SECONDS), "Readiness must actually commit in MySQL");
            ConfigurableApplicationContext context = contextReference.get();
            BrokerSession session = context.getBean(BrokerSession.class);
            BrokerRuntime runtime = context.getBean(BrokerRuntime.class);
            assertTrue(jdbc.queryForObject("SELECT failover_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
            assertTrue(jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));

            // Release only this test's identity lock; do not close Session and mask the missing withdrawal.
            var identityField = BrokerSession.class.getDeclaredField("identity");
            identityField.setAccessible(true);
            ((BrokerIdentityLock) identityField.get(session)).close();
            assertFalse(runtime.isReady(), "Concurrent identity check must latch the loss before publication returns");
            source.release.countDown();
            assertSame(context, startup.get(30, TimeUnit.SECONDS));
            assertFalse(jdbc.queryForObject("SELECT failover_ready FROM ast_brokers WHERE id=?", Boolean.class, broker),
                    "Publisher must withdraw a committed flag after observing identity lost before local publication");
            assertFalse(jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
            assertFalse(runtime.isReady());
        } finally {
            source.release.countDown();
            publisher.shutdown();
            assertTrue(publisher.awaitTermination(45, TimeUnit.SECONDS), "Startup thread must exit before schema cleanup");
            ConfigurableApplicationContext context = contextReference.get();
            if (context != null) {
                context.close();
            }
            admin.execute("DROP DATABASE " + schema);
        }
    }

    private static final class PublicationBarrier extends DelegatingDataSource {
        private final AtomicBoolean armed = new AtomicBoolean(true);
        private final CountDownLatch committed = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private PublicationBarrier(DriverManagerDataSource source) {
            super(source);
        }

        @Override
        public Connection getConnection() throws SQLException {
            return wrap(super.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return wrap(super.getConnection(username, password));
        }

        private Connection wrap(Connection connection) {
            AtomicBoolean publishing = new AtomicBoolean();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        if (method.getName().equals("prepareStatement") && arguments[0] instanceof String sql
                                && sql.contains("SET failover_ready=TRUE")) {
                            publishing.set(true);
                        }
                        Object result;
                        try {
                            result = method.invoke(connection, arguments);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                        if (method.getName().equals("commit") && publishing.get() && armed.compareAndSet(true, false)) {
                            committed.countDown();
                            if (!release.await(45, TimeUnit.SECONDS)) {
                                throw new SQLException("Test publication return barrier timed out");
                            }
                        }
                        return result;
                    });
        }
    }

    private static final class SourceBarrier extends DelegatingDataSource {
        private final AtomicBoolean armed = new AtomicBoolean(true);
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private SourceBarrier(DriverManagerDataSource source) {
            super(source);
        }

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = super.getConnection();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                                && args[0] instanceof String sql
                                && sql.startsWith("SELECT id,bucket_id FROM ast_bucket_transfers")
                                && armed.compareAndSet(true, false)) {
                            entered.countDown();
                            if (!release.await(30, TimeUnit.SECONDS)) {
                                throw new SQLException("Source lane barrier timed out");
                            }
                        }
                        try {
                            return method.invoke(connection, args);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }

    private static final class HeartbeatBarrier extends DelegatingDataSource {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private HeartbeatBarrier(DriverManagerDataSource source) { super(source); }

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = super.getConnection();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                                && args[0] instanceof String sql
                                && sql.equals("SELECT id FROM ast_brokers WHERE id=? AND instance_id=? FOR UPDATE")
                                && armed.compareAndSet(true, false)) {
                            entered.countDown();
                            boolean interrupted = false;
                            for (;;) {
                                try { release.await(); break; }
                                catch (InterruptedException failure) { interrupted = true; }
                            }
                            if (interrupted) Thread.currentThread().interrupt();
                        }
                        try { return method.invoke(connection, args); }
                        catch (InvocationTargetException failure) { throw failure.getCause(); }
                    });
        }
    }
}
