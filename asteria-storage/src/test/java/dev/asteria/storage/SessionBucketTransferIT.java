package dev.asteria.storage;

import java.time.Instant;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.*;

class SessionBucketTransferIT {
    @Test
    void handoffBindsTargetSessionAndAdvancesEpochOnlyAfterDrain() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        String name = "p4handoff_" + UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try (var metrics = TelemetryIT.metrics()) {
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String suffix = query < 0 ? "" : url.substring(query);
            DriverManagerDataSource source = new DriverManagerDataSource(
                    base.substring(0, base.lastIndexOf('/') + 1) + name + suffix, user, password);
            Flyway.configure().dataSource(source).load().migrate();
            JdbcBucketStore store = new JdbcBucketStore(source, Duration.ofSeconds(9),
                    new RebalanceMigrationPolicy(), metrics);
            store.initialize(64, List.of("a"));
            try (BrokerSession a = store.openSession("a", "a"); BrokerSession b = store.openSession("b", "b")) {
                JdbcBucketOwnershipRepository repository = new JdbcBucketOwnershipRepository(source);
                BucketData granted = repository.startupAcquire(repository.getOwnership(0), a).getOwnership();
                BucketWriteScope scope = new BucketWriteScope(0, "a", a.getInstanceId(), granted.getEpoch());
                assertTrue(repository.activate(scope, a).isApplied());
                BucketAuthorization authorization = new BucketAuthorization() {
                    public Optional<BucketWriteScope> currentScope(int id) {
                        return id == 0 ? Optional.of(scope) : Optional.empty();
                    }
                    public boolean isCurrent(BucketWriteScope candidate) {
                        return scope.sameGrant(candidate);
                    }
                };
                BucketTransferData transfer = store.requestTransfer(0, "b", Instant.now(), scope, a, authorization);
                store.advanceTransfers(a, Instant.now(), id -> false, authorization);
                assertEquals("DRAINING", store.getTransfer(transfer.getId()).getStatus());
                assertEquals(a.getInstanceId(), repository.getOwnership(0).getOwnerInstanceId());
                store.advanceTransfers(a, Instant.now(), id -> true, authorization);
                BucketData result = repository.getOwnership(0);
                assertEquals("COMPLETED", store.getTransfer(transfer.getId()).getStatus());
                TelemetryIT.assertCount(metrics, "bucket_rebalance_count", 1);
                TelemetryIT.assertCount(metrics, "bucket_failover_count", 0);
                assertEquals("b", result.getOwnerBrokerId());
                assertEquals(b.getInstanceId(), result.getOwnerInstanceId());
                assertEquals(scope.getEpoch() + 1, result.getEpoch());
                assertEquals("ACTIVE", result.getState());
                assertEquals(Duration.ofSeconds(9), Duration.between(result.getUpdatedAt(), result.getLeaseExpireAt()));

                BucketData next = repository.startupAcquire(repository.getOwnership(1), a).getOwnership();
                BucketWriteScope nextScope = new BucketWriteScope(1, "a", a.getInstanceId(), next.getEpoch());
                assertTrue(repository.activate(nextScope, a).isApplied());
                BucketAuthorization nextAuthorization = new BucketAuthorization() {
                    public Optional<BucketWriteScope> currentScope(int id) {
                        return id == 1 ? Optional.of(nextScope) : Optional.empty();
                    }

                    public boolean isCurrent(BucketWriteScope candidate) {
                        return nextScope.sameGrant(candidate);
                    }
                };
                BucketTransferData pending = store.requestTransfer(1, "b", Instant.now(), nextScope, a, nextAuthorization);
                JdbcTemplate jdbc = new JdbcTemplate(source);
                var before = jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=1");
                JdbcBucketStore overflowing = new JdbcBucketStore(source, Duration.ofMillis(Long.MAX_VALUE));
                assertThrows(ArithmeticException.class,
                        () -> overflowing.advanceTransfers(a, Instant.now(), id -> true, nextAuthorization));
                assertEquals(before, jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=1"));
                assertEquals("DRAINING", store.getTransfer(pending.getId()).getStatus());
            }
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
