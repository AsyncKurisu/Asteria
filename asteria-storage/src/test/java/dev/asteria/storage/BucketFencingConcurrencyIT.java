package dev.asteria.storage;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import static org.junit.jupiter.api.Assertions.*;

class BucketFencingConcurrencyIT {
    @Test
    void expiredWriterRollsBackBeforeConcurrentClaimAndDoesNotLockOtherBuckets() throws Exception {
        try (Fixture fixture = new Fixture()) {
            CountDownLatch writing = new CountDownLatch(1);
            CountDownLatch finish = new CountDownLatch(1);
            var pool = Executors.newFixedThreadPool(2);
            try {
                var writer = pool.submit(() -> assertThrows(BrokerFencedException.class,
                        () -> fixture.transaction.executeWithoutResult(status -> {
                            fixture.guard.lock(fixture.first, false);
                            fixture.jdbc.update("INSERT INTO test_bucket_writes VALUES (0,'must-rollback')");
                            writing.countDown();
                            try {
                                assertTrue(finish.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(interrupted);
                            }
                            fixture.guard.beforeCommit(fixture.first, false);
                        })));
                assertTrue(writing.await(5, TimeUnit.SECONDS));

                // The first transaction holds Bucket 0, not a cluster-wide write lock.
                var independent = pool.submit(() -> fixture.transaction.executeWithoutResult(status -> {
                    fixture.guard.lock(fixture.second, false);
                    fixture.jdbc.update("INSERT INTO test_bucket_writes VALUES (1,'committed')");
                    fixture.guard.beforeCommit(fixture.second, false);
                }));
                independent.get(3, TimeUnit.SECONDS);
                assertEquals(1, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM test_bucket_writes WHERE bucket_id=1", Integer.class));

                fixture.awaitExpiry(fixture.initial);
                var claim = pool.submit(() -> fixture.repository.tryClaimExpired(fixture.initial, fixture.candidate));
                finish.countDown();
                writer.get(5, TimeUnit.SECONDS);
                BucketOwnershipResult claimed = claim.get(5, TimeUnit.SECONDS);
                assertTrue(claimed.isApplied(), claimed.getReason());
                assertEquals(fixture.initial.getEpoch() + 1, claimed.getOwnership().getEpoch());
                assertEquals("b", claimed.getOwnership().getOwnerBrokerId());
                assertEquals(0, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM test_bucket_writes WHERE bucket_id=0", Integer.class));
            } finally {
                finish.countDown();
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void lockWaitUsesFreshDatabaseTimeAndRejectsExpiredScope() throws Exception {
        try (Fixture fixture = new Fixture()) {
            CountDownLatch locked = new CountDownLatch(1);
            CountDownLatch unlock = new CountDownLatch(1);
            var pool = Executors.newFixedThreadPool(2);
            try {
                var blocker = pool.submit(() -> fixture.transaction.executeWithoutResult(status -> {
                    fixture.jdbc.queryForList("SELECT id FROM ast_buckets WHERE id=0 FOR UPDATE");
                    locked.countDown();
                    try {
                        assertTrue(unlock.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                }));
                assertTrue(locked.await(5, TimeUnit.SECONDS));
                CountDownLatch submitted = new CountDownLatch(1);
                var delayed = pool.submit(() -> {
                    submitted.countDown();
                    assertThrows(BrokerFencedException.class, () -> fixture.transaction.executeWithoutResult(status -> {
                        fixture.guard.lock(fixture.first, false);
                        fixture.jdbc.update("INSERT INTO test_bucket_writes VALUES (0,'forbidden')");
                        fixture.guard.beforeCommit(fixture.first, false);
                    }));
                });
                assertTrue(submitted.await(5, TimeUnit.SECONDS));
                fixture.awaitExpiry(fixture.initial);
                unlock.countDown();
                blocker.get(5, TimeUnit.SECONDS);
                delayed.get(5, TimeUnit.SECONDS);
                assertEquals(0, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM test_bucket_writes", Integer.class));
            } finally {
                unlock.countDown();
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final String schema = "p4_m2_lock_" + UUID.randomUUID().toString().replace("-", "");
        private final JdbcTemplate admin;
        private final JdbcTemplate jdbc;
        private final BrokerSession owner;
        private final BrokerSession candidate;
        private final JdbcBucketOwnershipRepository repository;
        private final BucketData initial;
        private final BucketWriteScope first;
        private final BucketWriteScope second;
        private final BucketWriteGuard guard;
        private final TransactionTemplate transaction;

        private Fixture() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url, "Real MySQL required");
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String options = query < 0 ? "" : url.substring(query);
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            admin.execute("CREATE DATABASE `" + schema + "`");
            var source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + schema + options, user, password);
            Flyway.configure().dataSource(source).load().migrate();
            jdbc = new JdbcTemplate(source);
            jdbc.execute("CREATE TABLE test_bucket_writes (bucket_id INT PRIMARY KEY,marker VARCHAR(64) NOT NULL)");
            JdbcBucketStore buckets = new JdbcBucketStore(source);
            buckets.initialize(64, List.of("a"));
            owner = buckets.openSession("a", "a");
            candidate = buckets.openSession("b", "b");
            repository = new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(2));
            var longLease = new JdbcBucketOwnershipRepository(source, Duration.ofMinutes(1));
            BucketData independent = longLease.bindInitialOwnership(longLease.getOwnership(1), owner).getOwnership();
            initial = repository.bindInitialOwnership(repository.getOwnership(0), owner).getOwnership();
            first = new BucketWriteScope(0, "a", owner.getInstanceId(), initial.getEpoch());
            second = new BucketWriteScope(1, "a", owner.getInstanceId(), independent.getEpoch());
            Map<Integer, BucketWriteScope> scopes = Map.of(0, first, 1, second);
            BucketAuthorization authorization = new BucketAuthorization() {
                @Override
                public Optional<BucketWriteScope> currentScope(int id) {
                    return Optional.ofNullable(scopes.get(id));
                }

                @Override
                public boolean isCurrent(BucketWriteScope scope) {
                    return scope != null && scope.sameGrant(scopes.get(scope.getBucketId()));
                }
            };
            guard = new BucketWriteGuard(source, owner, authorization);
            transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
            transaction.setTimeout(10);
        }

        private void awaitExpiry(BucketData bucket) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class)
                    < bucket.getLeaseExpireAt().toEpochMilli()) {
                assertTrue(System.nanoTime() < deadline, "Database lease did not expire");
                Thread.sleep(10);
            }
        }

        @Override
        public void close() {
            try {
                candidate.close();
            } finally {
                try {
                    owner.close();
                } finally {
                    admin.execute("DROP DATABASE `" + schema + "`");
                }
            }
        }
    }
}
