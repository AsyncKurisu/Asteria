package dev.asteria.storage;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class JdbcRegistrationStoreIT {
    private DriverManagerDataSource source;
    private JdbcTemplate admin;
    private String schema;
    private BrokerSession a;
    private BrokerSession b;

    @BeforeEach
    void prepare() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "Real MySQL URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        schema = "p4registration_" + UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        int query = url.indexOf('?');
        String base = query < 0 ? url : url.substring(0, query);
        String suffix = query < 0 ? "" : url.substring(query);
        source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + schema + suffix, user, password);
        Flyway.configure().dataSource(source).load().migrate();
        JdbcBucketStore buckets = new JdbcBucketStore(source);
        a = buckets.openSession("a", "a");
        b = buckets.openSession("b", "b");
    }

    @AfterEach
    void cleanup() {
        if (a != null) {
            a.close();
        }
        if (b != null) {
            b.close();
        }
        if (admin != null && schema != null) {
            admin.execute("DROP DATABASE " + schema);
        }
    }

    @Test
    void enabledIsSharedAndSurvivesRegistrationAndHeartbeat() {
        JdbcRegistrationStore first = new JdbcRegistrationStore(source, a);
        JdbcRegistrationStore second = new JdbcRegistrationStore(source, b);
        JdbcTemplate jdbc = new JdbcTemplate(source);
        String id = java.util.UUID.randomUUID().toString();
        String app = "m5-enabled-" + id;
        WorkerRegistration worker = new WorkerRegistration(id, app, "localhost", 0,
                Set.of("orders"), Map.of(), 1, 2);
        try {
            first.register("a", worker, Instant.now());
            assertEquals(Map.of(id, true), first.enabledWorkers(java.util.List.of(id, "missing")));
            first.setEnabled(id, false);
            first.setEnabled(id, false);
            second.register("b", worker, Instant.now());
            second.heartbeat("b", id, 1, 1, 1, Instant.now());
            assertEquals(Map.of(id, false), second.enabledWorkers(java.util.List.of(id)));
            first.offline("a", id, Instant.now());
            first.register("a", worker, Instant.now());
            assertEquals(Map.of(id, false), first.enabledWorkers(java.util.List.of(id)));
            second.setEnabled(id, true);
            assertEquals(Map.of(id, true), first.enabledWorkers(java.util.List.of(id)));
            assertTrue(first.enabledWorkers(java.util.List.of()).isEmpty());
            assertThrows(java.util.NoSuchElementException.class, () -> first.setEnabled("missing", false));
        } finally {
            jdbc.update("DELETE FROM ast_worker_presence WHERE worker_id=?", id);
            jdbc.update("DELETE FROM ast_workers WHERE worker_id=?", id);
            jdbc.update("DELETE FROM ast_applications WHERE name=?", app);
        }
    }

    @Test
    void identifiersWithTrailingSpacesDoNotAliasOtherWorkersOrBrokers() {
        JdbcRegistrationStore store = new JdbcRegistrationStore(source, a);
        JdbcTemplate jdbc = new JdbcTemplate(source);
        String worker = UUID.randomUUID().toString();
        String application = "identity-" + worker;
        String broker = "a";
        Instant now = Instant.now();
        try {
            WorkerRegistration plain = new WorkerRegistration(worker, application, "localhost", 0,
                    Set.of("orders"), Map.of(), 1, 1);
            WorkerRegistration padded = new WorkerRegistration(worker + " ", application + " ", "localhost", 0,
                    Set.of("orders"), Map.of(), 1, 1);
            assertNotEquals(store.register(broker, plain, now), store.register(broker, padded, now));
            assertThrows(IllegalArgumentException.class, () -> new JdbcBucketStore(source).openSession(broker + " ", "a"));
            store.offline(broker, worker, now);
            assertTrue(jdbc.queryForObject("SELECT online FROM ast_worker_presence WHERE broker_id=? AND worker_id=?",
                    Boolean.class, broker, worker + " "));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_worker_presence WHERE broker_id=? AND worker_id=?",
                    Integer.class, broker + " ", worker));
        } finally {
            jdbc.update("DELETE FROM ast_worker_presence WHERE worker_id IN (?, ?)", worker, worker + " ");
            jdbc.update("DELETE FROM ast_workers WHERE worker_id IN (?, ?)", worker, worker + " ");
            jdbc.update("DELETE FROM ast_applications WHERE name IN (?, ?)", application, application + " ");
        }
    }

    @Test
    void persistsRegistrationAndIndependentBrokerPresence() {
        Flyway flyway = Flyway.configure().dataSource(source).load();
        assertEquals(0, flyway.migrate().migrationsExecuted);
        JdbcRegistrationStore store = new JdbcRegistrationStore(source, a);
        JdbcRegistrationStore other = new JdbcRegistrationStore(source, b);
        String worker = UUID.randomUUID().toString();
        String app = "test-" + UUID.randomUUID();
        WorkerRegistration data = new WorkerRegistration(worker, app, "localhost", 0,
                Set.of("orders"), Map.of("region", Set.of("east", "west")), 2, 3);
        Instant now = Instant.now();
        String appId = store.register("a", data, now);
        assertEquals(appId, other.register("b", data, now));
        store.heartbeat("a", worker, 1, 2, 1, now.plusSeconds(1));
        other.offline("b", worker, now.plusSeconds(2));
        JdbcTemplate jdbc = new JdbcTemplate(source);
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_applications WHERE name=?", Integer.class, app));
        assertTrue(jdbc.queryForObject("SELECT online FROM ast_worker_presence WHERE broker_id=? AND worker_id=?",
                Boolean.class, "a", worker));
        assertFalse(jdbc.queryForObject("SELECT online FROM ast_worker_presence WHERE broker_id=? AND worker_id=?",
                Boolean.class, "b", worker));
        assertEquals(2, jdbc.queryForObject("SELECT queued_count FROM ast_worker_presence WHERE broker_id=? AND worker_id=?",
                Integer.class, "a", worker));
        assertThrows(IllegalArgumentException.class, () -> store.register("a",
                new WorkerRegistration(worker, app + "-changed", "localhost", 0, Set.of("other"), Map.of(), 1, 1), now));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_applications WHERE name=?", Integer.class, app + "-changed"));
        store.offlineBroker("a", now);
        assertFalse(jdbc.queryForObject("SELECT online FROM ast_worker_presence WHERE broker_id=? AND worker_id=?",
                Boolean.class, "a", worker));
        jdbc.update("DELETE FROM ast_worker_presence WHERE worker_id=?", worker);
        jdbc.update("DELETE FROM ast_workers WHERE worker_id=?", worker);
        jdbc.update("DELETE FROM ast_applications WHERE id=?", appId);
    }
}
