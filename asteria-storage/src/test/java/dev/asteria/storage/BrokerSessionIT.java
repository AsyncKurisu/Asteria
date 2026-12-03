package dev.asteria.storage;

import java.time.Instant;
import java.time.Clock;
import java.time.Duration;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import static org.junit.jupiter.api.Assertions.*;

class BrokerSessionIT {
    @Test
    void legacyTransitionsUpdateMetadataUsingDatabaseTimeDespiteCallerClockSkew() {
        try (Fixture fixture = new Fixture()) {
            fixture.store.initialize(64, List.of(fixture.id));
            String target = fixture.id + "-target";
            Instant skewed = Clock.offset(Clock.systemUTC(), Duration.ofDays(10)).instant();
            fixture.store.registerBroker(fixture.id, "http://source", skewed);
            fixture.store.registerBroker(target, "http://target", skewed);
            fixture.jdbc.update("UPDATE ast_buckets SET updated_at_ms=0 WHERE id=0");
            long before = fixture.jdbc.queryForObject(
                    "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
            BucketTransferData cancelled = fixture.store.requestTransfer(0, target, skewed);
            assertTrue(fixture.store.getBucket(0).getUpdatedAt().toEpochMilli() >= before);
            fixture.jdbc.update("UPDATE ast_buckets SET updated_at_ms=0 WHERE id=0");
            fixture.store.cancelTransfer(cancelled.getId(), skewed);
            assertTrue(fixture.store.getBucket(0).getUpdatedAt().toEpochMilli() >= before);
            fixture.store.requestTransfer(0, target, skewed);
            fixture.store.advanceTransfers(fixture.id, skewed, bucket -> true);
            long after = fixture.jdbc.queryForObject(
                    "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
            BucketData transferred = fixture.store.getBucket(0);
            assertTrue(transferred.getUpdatedAt().toEpochMilli() >= before);
            assertTrue(transferred.getUpdatedAt().toEpochMilli() <= after);
            assertEquals(transferred.getUpdatedAt().plusSeconds(30), transferred.getLeaseExpireAt());
            assertEquals(2L, transferred.getEpoch());
            fixture.store.initialize(64, List.of(fixture.id));
            assertEquals(2L, fixture.store.getBucket(0).getEpoch());
            assertEquals(target, fixture.store.getBucket(0).getOwnerBrokerId());
            assertEquals(transferred.getLeaseExpireAt(), fixture.store.getBucket(0).getLeaseExpireAt());
        }
    }
    @Test
    void explicitSessionWinsWhenLegacyRegistrationAlreadyReadAnAbsentMember() throws Exception {
        try (Fixture fixture = new Fixture()) {
            CountDownLatch absentRead = new CountDownLatch(1);
            CountDownLatch continueLegacy = new CountDownLatch(1);
            JdbcBucketStore legacy = new JdbcBucketStore(new PausedMemberRead(fixture.source, absentRead, continueLegacy));
            var executor = Executors.newSingleThreadExecutor();
            try {
                var pending = executor.submit(() -> legacy.registerBroker(fixture.id, "http://legacy", Instant.EPOCH));
                assertTrue(absentRead.await(5, TimeUnit.SECONDS), "Legacy registration must read an absent row first");
                try (BrokerSession current = fixture.store.openSession(fixture.id, "http://current")) {
                    var expected = fixture.jdbc.queryForMap("SELECT * FROM ast_brokers WHERE id=?", fixture.id);
                    continueLegacy.countDown();
                    var failed = assertThrows(java.util.concurrent.ExecutionException.class,
                            () -> pending.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(IllegalStateException.class, failed.getCause());
                    assertEquals(expected, fixture.jdbc.queryForMap("SELECT * FROM ast_brokers WHERE id=?", fixture.id));
                    assertTrue(current.isValid());
                }
            } finally {
                continueLegacy.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }
    @Test
    void twoRealJvmProcessesCannotShareTheSameBrokerId() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Path temporary = Files.createTempDirectory(Path.of("target"), "p4-m1-session-");
            Path firstReady = temporary.resolve("first.ready");
            Process first = startProcess(fixture, firstReady, temporary.resolve("first.log"));
            try {
                awaitFile(firstReady);
                String instance = Files.readString(firstReady);
                assertTrue(instance.startsWith("READY:"), instance);
                Path secondReady = temporary.resolve("second.ready");
                Process second = startProcess(fixture, secondReady, temporary.resolve("second.log"));
                try {
                    assertTrue(second.waitFor(15, TimeUnit.SECONDS), "Duplicate session process must exit");
                    assertEquals(2, second.exitValue());
                    assertTrue(Files.readString(secondReady).contains("Broker identity already active"));
                    assertEquals(instance.substring("READY:".length()), fixture.jdbc.queryForObject(
                            "SELECT instance_id FROM ast_brokers WHERE id=?", String.class, fixture.id));
                } finally {
                    stopProcess(second);
                }
                first.getOutputStream().write(1);
                first.getOutputStream().flush();
                assertTrue(first.waitFor(15, TimeUnit.SECONDS), "Session holder must close cleanly");
                assertEquals(0, first.exitValue());
                assertEquals("OFFLINE", fixture.jdbc.queryForObject(
                        "SELECT status FROM ast_brokers WHERE id=?", String.class, fixture.id));
            } finally {
                stopProcess(first);
            }
        }
    }

    @Test
    void oldSessionCloseCannotMarkAReplacementMemberOffline() {
        try (Fixture fixture = new Fixture()) {
            BrokerSession old = fixture.store.openSession(fixture.id, "http://127.0.0.1");
            String replacement = UUID.randomUUID().toString();
            fixture.jdbc.update("UPDATE ast_brokers SET instance_id=?,status='ONLINE' WHERE id=?", replacement, fixture.id);
            old.close();
            assertFalse(old.isValid());
            assertEquals(replacement, fixture.jdbc.queryForObject(
                    "SELECT instance_id FROM ast_brokers WHERE id=? AND status='ONLINE'", String.class, fixture.id));
            old.close();
        }
    }
    @Test
    void sessionOwnsStableIdentityAndRestartCreatesAnotherInstance() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String firstInstance;
            try (BrokerSession session = fixture.store.openSession(fixture.id, "http://127.0.0.1")) {
                firstInstance = session.getInstanceId();
                assertEquals(firstInstance, UUID.fromString(firstInstance).toString());
                assertEquals(firstInstance, fixture.jdbc.queryForObject(
                        "SELECT instance_id FROM ast_brokers WHERE id=?", String.class, fixture.id));
                assertThrows(IllegalStateException.class,
                        () -> fixture.store.openSession(fixture.id, "http://127.0.0.1"));
                assertTrue(session.isValid());
            }
            try (BrokerSession next = fixture.store.openSession(fixture.id, "http://127.0.0.1")) {
                assertNotEquals(firstInstance, next.getInstanceId());
            }
            assertEquals("OFFLINE", fixture.jdbc.queryForObject(
                    "SELECT status FROM ast_brokers WHERE id=?", String.class, fixture.id));
        }
    }

    @Test
    void legacyMemberWritesCannotOverwriteExplicitSession() throws Exception {
        try (Fixture fixture = new Fixture(); BrokerSession session = fixture.store.openSession(fixture.id, "http://127.0.0.1")) {
            String before = fixture.jdbc.queryForMap("SELECT * FROM ast_brokers WHERE id=?", fixture.id).toString();
            assertThrows(IllegalStateException.class,
                    () -> fixture.store.registerBroker(fixture.id, "http://replacement", Instant.now()));
            assertThrows(IllegalStateException.class, () -> fixture.store.heartbeat(fixture.id, Instant.now()));
            fixture.store.offline(fixture.id, Instant.now());
            assertEquals(before, fixture.jdbc.queryForMap("SELECT * FROM ast_brokers WHERE id=?", fixture.id).toString());
        }
    }

    @Test
    void initializerKeepsUnboundReservationAndRejectsBoundMap() {
        try (Fixture fixture = new Fixture()) {
            fixture.store.initialize(64, List.of(fixture.id));
            var before = fixture.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id");
            fixture.store.initialize(64, List.of(fixture.id));
            assertEquals(before, fixture.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
            assertEquals(64, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets "
                    + "WHERE epoch=1 AND owner_instance_id IS NULL AND state='ACTIVE' "
                    + "AND lease_expire_at_ms=updated_at_ms+30000", Integer.class));
            fixture.jdbc.update("UPDATE ast_buckets SET owner_instance_id=? WHERE id=0", UUID.randomUUID().toString());
            assertThrows(IllegalStateException.class, () -> fixture.store.initialize(64, List.of(fixture.id)));
        }
    }

    @Test
    void legacyHandoffIncrementsEpochAndCannotTouchBoundOwnership() {
        try (Fixture fixture = new Fixture()) {
            fixture.store.initialize(64, List.of(fixture.id));
            String target = fixture.id + "-target";
            Instant now = Instant.now();
            fixture.store.registerBroker(fixture.id, "http://source", now);
            fixture.store.registerBroker(target, "http://target", now);
            BucketTransferData transfer = fixture.store.requestTransfer(0, target, now);
            fixture.store.advanceTransfers(fixture.id, now, bucket -> true);
            assertEquals("COMPLETED", fixture.store.getTransfer(transfer.getId()).getStatus());
            assertEquals(2L, fixture.jdbc.queryForObject("SELECT epoch FROM ast_buckets WHERE id=0", Long.class));
            fixture.jdbc.update("UPDATE ast_buckets SET owner_instance_id=? WHERE id=1", UUID.randomUUID().toString());
            assertThrows(IllegalStateException.class, () -> fixture.store.requestTransfer(1, target, now));
        }
    }

    private static Process startProcess(Fixture fixture, Path ready, Path log) throws Exception {
        String executable = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
        if (!Files.exists(Path.of(executable))) {
            executable = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        }
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        return new ProcessBuilder(executable, "-cp", classpath, BrokerSessionProcess.class.getName(),
                fixture.source.getUrl(), fixture.id, ready.toAbsolutePath().toString())
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    private static void awaitFile(Path file) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!Files.exists(file) && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(Files.exists(file), "Child JVM did not become ready");
    }

    private static void stopProcess(Process process) throws Exception {
        if (!process.isAlive()) {
            return;
        }
        process.destroy();
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS), "Test child process must exit");
        }
    }

    /** Pauses only the empty legacy lookup; all SQL still executes against real MySQL. */
    private static final class PausedMemberRead extends DelegatingDataSource {
        private final CountDownLatch observed;
        private final CountDownLatch resume;

        private PausedMemberRead(DataSource source, CountDownLatch observed, CountDownLatch resume) {
            super(source);
            this.observed = observed;
            this.resume = resume;
        }

        @Override
        public Connection getConnection() throws SQLException {
            Connection actual = super.getConnection();
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        Object value = invoke(actual, method, arguments);
                        if (method.getName().equals("prepareStatement") && arguments[0] instanceof String sql
                                && sql.equals("SELECT instance_id FROM ast_brokers WHERE id=? FOR UPDATE")) {
                            return pausedStatement((PreparedStatement) value);
                        }
                        return value;
                    });
        }

        private PreparedStatement pausedStatement(PreparedStatement actual) {
            return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{PreparedStatement.class}, (proxy, method, arguments) -> {
                        Object value = invoke(actual, method, arguments);
                        if (method.getName().equals("executeQuery")) {
                            ResultSet rows = (ResultSet) value;
                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ResultSet.class},
                                    (resultProxy, resultMethod, resultArguments) -> {
                                        Object result = invoke(rows, resultMethod, resultArguments);
                                        if (resultMethod.getName().equals("next") && Boolean.FALSE.equals(result)) {
                                            observed.countDown();
                                            if (!resume.await(5, TimeUnit.SECONDS)) {
                                                throw new SQLException("Test barrier was not released");
                                            }
                                        }
                                        return result;
                                    });
                        }
                        return value;
                    });
        }

        private static Object invoke(Object actual, Method method, Object[] arguments) throws Throwable {
            try {
                return method.invoke(actual, arguments);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final String schema = "p4m1_session_" + UUID.randomUUID().toString().replace("-", "");
        private final String id = "p4m1-" + UUID.randomUUID();
        private final JdbcTemplate admin;
        private final JdbcTemplate jdbc;
        private final DriverManagerDataSource source;
        private final JdbcBucketStore store;

        private Fixture() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url, "Real MySQL test URL required");
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            admin.execute("CREATE DATABASE " + schema);
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String suffix = query < 0 ? "" : url.substring(query);
            source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1)
                    + schema + suffix, user, password);
            jdbc = new JdbcTemplate(source);
            Flyway.configure().dataSource(source).load().migrate();
            store = new JdbcBucketStore(source);
        }

        @Override
        public void close() {
            admin.execute("DROP DATABASE " + schema);
        }
    }
}
