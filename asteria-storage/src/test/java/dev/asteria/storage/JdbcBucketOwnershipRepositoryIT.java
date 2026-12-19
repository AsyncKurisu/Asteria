package dev.asteria.storage;

import java.sql.Connection;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.junit.jupiter.api.Assertions.*;

class JdbcBucketOwnershipRepositoryIT {
    @Test
    void batchRenewalSkipsLockedExpiredAndStaleGrantsWithoutExtendingThem() throws Exception {
        try (Schema schema = new Schema(); BrokerSession a = schema.store.openSession("a", "a");
             var lock = schema.source.getConnection()) {
            var scopes = new java.util.ArrayList<BucketWriteScope>();
            for (int id : java.util.List.of(0, 2, 4, 6, 8)) {
                var result = schema.repo.bindInitialOwnership(schema.repo.getOwnership(id), a);
                assertTrue(result.isApplied());
                var scope = new BucketWriteScope(id, "a", a.getInstanceId(), result.getOwnership().getEpoch());
                assertTrue(schema.repo.activate(scope, a).isApplied());
                scopes.add(scope);
            }
            schema.expire(2);
            schema.jdbc.update("UPDATE ast_buckets SET epoch=epoch+1 WHERE id=4");
            var expired = schema.repo.getOwnership(2);
            var stale = schema.repo.getOwnership(4);
            var hot = schema.repo.getOwnership(6);
            lock.setAutoCommit(false);
            try (var st = lock.createStatement()) {
                st.executeQuery("SELECT id FROM ast_buckets WHERE id=6 FOR UPDATE").close();
                var renewed = schema.repo.renewActive(scopes, a);
                assertEquals(java.util.Set.of(0, 8), renewed.keySet());
                for (var result : renewed.values()) {
                    assertTrue(result.isApplied());
                    assertTrue(result.getDatabaseTime().isBefore(result.getOwnership().getLeaseExpireAt()));
                    assertSnapshot(result.getOwnership(), schema.repo.getOwnership(result.getOwnership().getId()));
                }
            } finally {
                lock.rollback();
            }
            assertSnapshot(expired, schema.repo.getOwnership(2));
            assertSnapshot(stale, schema.repo.getOwnership(4));
            assertSnapshot(hot, schema.repo.getOwnership(6));
        }
    }

    @Test
    void restartRequiresExpiredLeaseAndEpochAdvancesOnEveryClaim() {
        try (Schema schema = new Schema(); BrokerSession b = schema.store.openSession("b", "b")) {
            BucketData initial = schema.repo.getOwnership(0);
            assertFalse(schema.repo.bindInitialOwnership(initial, b).isApplied());
            assertFalse(schema.repo.renew(0, b, initial.getEpoch()).isApplied());
            BrokerSession first = schema.store.openSession("a", "a");
            BucketOwnershipResult bound = schema.repo.bindInitialOwnership(initial, first);
            assertTrue(bound.isApplied());
            BucketData beforeRenew = bound.getOwnership();
            first.close();
            try (BrokerSession next = schema.store.openSession("a", "a")) {
                assertFalse(schema.repo.renew(0, next, beforeRenew.getEpoch()).isApplied());
                assertFalse(schema.repo.tryClaimExpired(beforeRenew, next).isApplied());
                first.close();
                assertTrue(next.isValid());
                schema.expire(0);
                BucketOwnershipResult claimed = schema.repo.tryClaimExpired(schema.repo.getOwnership(0), next);
                assertTrue(claimed.isApplied());
                assertEquals(beforeRenew.getEpoch() + 1, claimed.getOwnership().getEpoch());
                assertTrue(schema.repo.release(0, next, claimed.getOwnership().getEpoch()).isApplied());
                BucketOwnershipResult reclaimed = schema.repo.tryClaimExpired(schema.repo.getOwnership(0), b);
                assertTrue(reclaimed.isApplied());
                assertEquals(claimed.getOwnership().getEpoch() + 1, reclaimed.getOwnership().getEpoch());
            }
        }
    }

    @Test
    void checksOverflowAndUsesDatabaseTime() {
        try (Schema schema = new Schema(); BrokerSession a = schema.store.openSession("a", "a")) {
            long before = schema.now();
            BucketOwnershipResult bound = schema.repo.bindInitialOwnership(schema.repo.getOwnership(0), a);
            long after = schema.now();
            assertTrue(bound.isApplied());
            long expiry = bound.getOwnership().getLeaseExpireAt().toEpochMilli();
            assertTrue(expiry >= before + 30000 && expiry <= after + 30000);
            schema.expire(1);
            schema.jdbc.update("UPDATE ast_buckets SET epoch=? WHERE id=1", Long.MAX_VALUE);
            BucketData maxEpoch = schema.repo.getOwnership(1);
            assertFalse(schema.repo.tryClaimExpired(maxEpoch, a).isApplied());
            assertSnapshot(maxEpoch, schema.repo.getOwnership(1));
            schema.jdbc.update("UPDATE ast_buckets SET epoch=1 WHERE id=1");
            BucketData expired = schema.repo.getOwnership(1);
            JdbcBucketOwnershipRepository huge = new JdbcBucketOwnershipRepository(schema.source, Duration.ofMillis(Long.MAX_VALUE));
            assertFalse(huge.tryClaimExpired(expired, a).isApplied());
            assertSnapshot(expired, schema.repo.getOwnership(1));
        }
    }

    @Test
    void bindRenewReleaseAndRejectStaleSessions() {
        try (Schema schema = new Schema(); BrokerSession a = schema.store.openSession("a", "a")) {
            BucketData initial = schema.repo.getOwnership(0);
            BucketOwnershipResult bound = schema.repo.bindInitialOwnership(initial, a);
            assertTrue(bound.isApplied());
            assertEquals(initial.getEpoch() + 1, bound.getOwnership().getEpoch());
            assertEquals("RECOVERING", bound.getOwnership().getState());
            assertEquals(a.getInstanceId(), bound.getOwnership().getOwnerInstanceId());
            assertFalse(schema.repo.bindInitialOwnership(initial, a).isApplied());
            assertTrue(schema.repo.renew(0, a, bound.getOwnership().getEpoch()).isApplied());
            assertFalse(schema.repo.tryClaimExpired(bound.getOwnership(), a).isApplied());
            assertFalse(schema.repo.renew(0, a, bound.getOwnership().getEpoch() - 1).isApplied());
            assertTrue(schema.repo.release(0, a, bound.getOwnership().getEpoch()).isApplied());
            assertFalse(schema.repo.renew(0, a, bound.getOwnership().getEpoch()).isApplied());
            a.close();
            assertFalse(schema.repo.renew(0, a, bound.getOwnership().getEpoch()).isApplied());
        }
    }

    @Test
    void concurrentClaimHasOneWinnerAndRejectsStaleSnapshot() throws Exception {
        try (Schema schema = new Schema(); BrokerSession a = schema.store.openSession("a", "a");
             BrokerSession b = schema.store.openSession("b", "b")) {
            schema.expire(0);
            BucketData expected = schema.repo.getOwnership(0);
            schema.jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms=lease_expire_at_ms-1 WHERE id=0");
            assertFalse(schema.repo.tryClaimExpired(expected, a).isApplied());
            expected = schema.repo.getOwnership(0);
            BucketData claimSnapshot = expected;
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                java.util.concurrent.CyclicBarrier start = new java.util.concurrent.CyclicBarrier(2);
                Future<BucketOwnershipResult> first = executor.submit(() -> {
                    start.await();
                    return schema.repo.tryClaimExpired(claimSnapshot, a);
                });
                Future<BucketOwnershipResult> second = executor.submit(() -> {
                    start.await();
                    return schema.repo.tryClaimExpired(claimSnapshot, b);
                });
                assertNotEquals(first.get(10, TimeUnit.SECONDS).isApplied(), second.get(10, TimeUnit.SECONDS).isApplied());
                assertEquals(expected.getEpoch() + 1, schema.repo.getOwnership(0).getEpoch());
                assertFalse(schema.repo.tryClaimExpired(expected, a).isApplied());
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void waitingPastDeadlineCannotRenewAndOtherBucketMakesProgress() throws Exception {
        try (Schema schema = new Schema(); BrokerSession a = schema.store.openSession("a", "a");
             Connection lock = schema.source.getConnection()) {
            BucketOwnershipResult bound = schema.repo.bindInitialOwnership(schema.repo.getOwnership(0), a);
            assertTrue(bound.isApplied());
            schema.jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms=" + Schema.NOW + "+800 WHERE id=0");
            lock.setAutoCommit(false);
            lock.createStatement().executeQuery("SELECT id FROM ast_buckets WHERE id=0 FOR UPDATE").close();
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<BucketOwnershipResult> waiting = executor.submit(() -> schema.repo.renew(0, a, bound.getOwnership().getEpoch()));
                assertThrows(java.util.concurrent.TimeoutException.class, () -> waiting.get(200, TimeUnit.MILLISECONDS));
                schema.expire(1);
                assertTrue(schema.repo.tryClaimExpired(schema.repo.getOwnership(1), a).isApplied());
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (schema.jdbc.queryForObject("SELECT lease_expire_at_ms <= " + Schema.NOW + " FROM ast_buckets WHERE id=0", Boolean.class) == Boolean.FALSE
                        && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                assertTrue(schema.jdbc.queryForObject("SELECT lease_expire_at_ms <= " + Schema.NOW + " FROM ast_buckets WHERE id=0", Boolean.class));
                lock.commit();
                assertFalse(waiting.get(10, TimeUnit.SECONDS).isApplied());
            } finally {
                lock.rollback();
                executor.shutdownNow();
            }
        }
    }

    @Test
    void grantThatExpiresAfterUpdateRollsBackAllOwnershipFields() {
        try (Schema schema = new Schema(); BrokerSession a = schema.store.openSession("a", "a")) {
            BucketData before = schema.repo.getOwnership(0);
            schema.jdbc.execute("CREATE TRIGGER delay_bucket_grant AFTER UPDATE ON ast_buckets "
                    + "FOR EACH ROW DO SLEEP(0.15)");
            var shortLease = new JdbcBucketOwnershipRepository(schema.source, Duration.ofMillis(20));
            BucketOwnershipResult result = shortLease.bindInitialOwnership(before, a);
            assertFalse(result.isApplied());
            assertEquals("GRANT_EXPIRED", result.getReason());
            assertSnapshot(before, schema.repo.getOwnership(0));
        }
    }

    @Test
    void failedUpdateRollsBackAndPendingTransferBlocksClaim() {
        try (Schema schema = new Schema(); BrokerSession a = schema.store.openSession("a", "a")) {
            schema.expire(0);
            BucketData expected = schema.repo.getOwnership(0);
            java.util.Map<String, Object> bucketBefore = schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0");
            java.util.Map<String, Object> memberBefore = schema.jdbc.queryForMap("SELECT * FROM ast_brokers WHERE id='a'");
            schema.jdbc.execute("CREATE TRIGGER reject_bucket_update BEFORE UPDATE ON ast_buckets FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected failure'");
            assertThrows(org.springframework.dao.DataAccessException.class, () -> schema.repo.tryClaimExpired(expected, a));
            schema.jdbc.execute("DROP TRIGGER reject_bucket_update");
            assertEquals(bucketBefore, schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0"));
            assertEquals(memberBefore, schema.jdbc.queryForMap("SELECT * FROM ast_brokers WHERE id='a'"));
            schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms) VALUES(?,0,'a','b','DRAINING',0)", UUID.randomUUID().toString());
            assertFalse(schema.repo.tryClaimExpired(expected, a).isApplied());
        }
    }

    private static void assertSnapshot(BucketData expected, BucketData actual) {
        assertEquals(expected.getId(), actual.getId());
        assertEquals(expected.getOwnerBrokerId(), actual.getOwnerBrokerId());
        assertEquals(expected.getOwnerInstanceId(), actual.getOwnerInstanceId());
        assertEquals(expected.getState(), actual.getState());
        assertEquals(expected.getTransferId(), actual.getTransferId());
        assertEquals(expected.getEpoch(), actual.getEpoch());
        assertEquals(expected.getLeaseExpireAt(), actual.getLeaseExpireAt());
        assertEquals(expected.getUpdatedAt(), actual.getUpdatedAt());
    }

    private static final class Schema implements AutoCloseable {
        private static final String NOW = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED)";
        private final String name = "p4own_" + UUID.randomUUID().toString().replace("-", "");
        private final JdbcTemplate admin;
        private final DriverManagerDataSource source;
        private final JdbcTemplate jdbc;
        private final JdbcBucketStore store;
        private final JdbcBucketOwnershipRepository repo;

        private Schema() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
            int query = url.indexOf('?');
            String suffix = query < 0 ? "" : url.substring(query);
            String base = query < 0 ? url : url.substring(0, query);
            source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + name + suffix, user, password);
            Flyway.configure().dataSource(source).load().migrate();
            jdbc = new JdbcTemplate(source);
            store = new JdbcBucketStore(source);
            store.initialize(64, java.util.List.of("a", "b"));
            repo = new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(30));
        }

        private void expire(int id) {
            jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms=" + NOW + "-1 WHERE id=?", id);
        }

        private long now() {
            return jdbc.queryForObject("SELECT " + NOW, Long.class);
        }

        @Override
        public void close() {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
