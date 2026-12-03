package dev.asteria.storage;

import java.util.UUID;
import java.util.Map;
import java.util.Set;
import java.time.Instant;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RegistrationSessionFencingIT {
    @Test
    void closedSessionCannotChangeWorkerEnabledState() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        String name = "p4presence_" + UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try {
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String suffix = query < 0 ? "" : url.substring(query);
            DriverManagerDataSource source = new DriverManagerDataSource(
                    base.substring(0, base.lastIndexOf('/') + 1) + name + suffix, user, password);
            Flyway.configure().dataSource(source).load().migrate();
            BrokerSession session = new JdbcBucketStore(source).openSession("a", "a");
            JdbcRegistrationStore registrations = new JdbcRegistrationStore(source, session);
            WorkerRegistration worker = new WorkerRegistration("worker", "app", "localhost", 0,
                    Set.of("handler"), Map.of(), 1, 1);
            registrations.register("a", worker, Instant.now());
            session.close();
            try (BrokerSession replacement = new JdbcBucketStore(source).openSession("a", "a")) {
                JdbcRegistrationStore current = new JdbcRegistrationStore(source, replacement);
                current.register("a", worker, Instant.now());
                assertThrows(BrokerFencedException.class, () -> registrations.setEnabled("worker", false));
                assertThrows(BrokerFencedException.class, () -> registrations.offline("a", "worker", Instant.now()));
                assertThrows(BrokerFencedException.class,
                        () -> registrations.heartbeat("a", "worker", 0, 0, 1, Instant.now()));
                JdbcTemplate jdbc = new JdbcTemplate(source);
                assertTrue(jdbc.queryForObject("SELECT enabled FROM ast_workers WHERE worker_id='worker'", Boolean.class));
                assertTrue(jdbc.queryForObject("SELECT online FROM ast_worker_presence WHERE broker_id='a' "
                        + "AND worker_id='worker'", Boolean.class));
            }
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
