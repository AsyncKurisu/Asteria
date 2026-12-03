package dev.asteria.storage;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import static org.junit.jupiter.api.Assertions.*;

class BucketWriteGuardIT {
    @Test
    void expiryBeforeCommitRollsBackProtectedWrite() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        String name = "p4guard_" + UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try {
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String suffix = query < 0 ? "" : url.substring(query);
            DriverManagerDataSource source = new DriverManagerDataSource(
                    base.substring(0, base.lastIndexOf('/') + 1) + name + suffix, user, password);
            Flyway.configure().dataSource(source).load().migrate();
            JdbcTemplate jdbc = new JdbcTemplate(source);
            JdbcBucketStore store = new JdbcBucketStore(source);
            store.initialize(64, List.of("a"));
            try (BrokerSession session = store.openSession("a", "a")) {
                JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(30));
                BucketData granted = repo.bindInitialOwnership(repo.getOwnership(0), session).getOwnership();
                BucketWriteScope scope = new BucketWriteScope(0, "a", session.getInstanceId(), granted.getEpoch());
                BucketAuthorization authorization = new BucketAuthorization() {
                    public Optional<BucketWriteScope> currentScope(int id) {
                        return id == 0 ? Optional.of(scope) : Optional.empty();
                    }

                    public boolean isCurrent(BucketWriteScope candidate) {
                        return scope.sameGrant(candidate);
                    }
                };
                BucketWriteGuard guard = new BucketWriteGuard(source, session, authorization);
                TransactionTemplate transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
                transaction.executeWithoutResult(status -> guard.requireRootAdmission());
                new JdbcRebalanceStore(source).requestDrain(session);
                assertThrows(BrokerRetiringException.class,
                        () -> transaction.executeWithoutResult(status -> guard.requireRootAdmission()));
                new JdbcRebalanceStore(source).cancelDrain(session, false);
                assertThrows(BrokerFencedException.class, () -> transaction.executeWithoutResult(status -> {
                    guard.lock(scope, false);
                    jdbc.update("UPDATE ast_cluster_config SET bucket_count=65 WHERE id=1");
                    jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms=0 WHERE id=0");
                    guard.beforeCommit(scope, false);
                }));
                assertEquals(64, jdbc.queryForObject("SELECT bucket_count FROM ast_cluster_config WHERE id=1", Integer.class));
                assertTrue(repo.getOwnership(0).getLeaseExpireAt().toEpochMilli() > 0);
            }
            try (BrokerSession replacement = store.openSession("a", "replacement")) {
                BucketAuthorization none = new BucketAuthorization() {
                    public Optional<BucketWriteScope> currentScope(int id) {
                        return Optional.empty();
                    }

                    public boolean isCurrent(BucketWriteScope candidate) {
                        return false;
                    }
                };
                BucketOwnershipException routing = new BucketWriteGuard(source, replacement, none).ownershipException(0);
                assertEquals(Boolean.FALSE, routing.getValid());
                assertNull(routing.getOwnerBrokerId());
                assertNull(routing.getOwnerHttpAddress());
                var safeToClose = new java.util.concurrent.atomic.AtomicBoolean(false);
                replacement.guardClose(safeToClose::get);
                assertThrows(IllegalStateException.class, replacement::close);
                assertTrue(replacement.isValid(), "Identity must remain held while a writer is running");
                safeToClose.set(true);
            }
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
