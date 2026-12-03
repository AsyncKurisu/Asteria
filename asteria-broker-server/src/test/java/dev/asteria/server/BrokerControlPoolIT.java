package dev.asteria.server;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class BrokerControlPoolIT {
    @Test
    void exhaustedPoolIsolatesBucketAndManagerCloses() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "real MySQL URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        var admin = new org.springframework.jdbc.core.JdbcTemplate(
                new org.springframework.jdbc.datasource.DriverManagerDataSource(url, user, password));
        String schema = "p4_pool_" + java.util.UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema);
        try (HikariDataSource pool = new HikariDataSource()) {
            pool.setJdbcUrl(url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema));
            pool.setUsername(user);
            pool.setPassword(password);
            pool.setMaximumPoolSize(2);
            BrokerConfiguration.configureControlPool(pool, Duration.ofSeconds(1));
            org.flywaydb.core.Flyway.configure().dataSource(pool)
                    .placeholders(java.util.Map.of("bucketCount", "1")).load().migrate();
            var buckets = new dev.asteria.storage.JdbcBucketStore(pool);
            try (var session = buckets.openSession("pool-test-" + java.util.UUID.randomUUID(), "http://localhost")) {
                buckets.initializeForSession(1, java.util.List.of(session.getBrokerId()), session);
                var repository = new dev.asteria.storage.JdbcBucketOwnershipRepository(pool,
                        Duration.ofSeconds(3), Duration.ofSeconds(1));
                var manager = new dev.asteria.broker.cluster.BucketLeaseManager(repository, session,
                        Duration.ofSeconds(1), 1);
                try {
                    manager.start(scope -> { });
                    long readyDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                    while (manager.currentScope(0).isEmpty() && System.nanoTime() < readyDeadline) {
                        Thread.sleep(20);
                    }
                    assertTrue(manager.currentScope(0).isPresent(), "initial grant unavailable");
                    try (Connection occupied = pool.getConnection()) {
                        long isolationDeadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                        while (manager.currentScope(0).isPresent() && System.nanoTime() < isolationDeadline) {
                            Thread.sleep(20);
                        }
                        assertTrue(manager.currentScope(0).isEmpty(), "pool failure must isolate the grant");
                        long started = System.nanoTime();
                        manager.close();
                        assertTrue(System.nanoTime() - started < Duration.ofSeconds(4).toNanos());
                    }
                } finally {
                    manager.close();
                }
            }
        } finally {
            admin.execute("DROP DATABASE " + schema);
        }
    }

    @Test
    void exhaustedPoolFailsWithinRenewalInterval() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "real MySQL URL required");
        try (HikariDataSource pool = new HikariDataSource()) {
            pool.setJdbcUrl(url);
            pool.setUsername(System.getenv("ASTERIA_TEST_MYSQL_USER"));
            pool.setPassword(System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
            pool.setMaximumPoolSize(1);
            pool.setConnectionTimeout(30_000);
            BrokerConfiguration.configureControlPool(pool, Duration.ofSeconds(1));
            try (Connection occupied = pool.getConnection()) {
                long start = System.nanoTime();
                assertThrows(SQLException.class, pool::getConnection);
                assertTrue(System.nanoTime() - start < Duration.ofSeconds(2).toNanos());
                assertEquals(500, pool.getConnectionTimeout());
            }
        }
    }

    @Test
    void startedPoolWithUnsafeTimeoutIsRejected() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "real MySQL URL required");
        try (HikariDataSource pool = new HikariDataSource()) {
            pool.setJdbcUrl(url);
            pool.setUsername(System.getenv("ASTERIA_TEST_MYSQL_USER"));
            pool.setPassword(System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
            pool.setConnectionTimeout(30_000);
            try (Connection ignored = pool.getConnection()) {
                assertThrows(IllegalStateException.class,
                        () -> BrokerConfiguration.configureControlPool(pool, Duration.ofSeconds(1)));
            }
        }
    }
}
