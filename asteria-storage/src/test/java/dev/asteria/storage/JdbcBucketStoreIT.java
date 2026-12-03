package dev.asteria.storage;

import java.util.UUID;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import java.time.Instant;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class JdbcBucketStoreIT {
    @Test
    void initializationTransferCancellationAndSessionIdentity() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
        DriverManagerDataSource admin = new DriverManagerDataSource(url,
                System.getenv("ASTERIA_TEST_MYSQL_USER"), System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
        String schema = "m10_buckets_" + java.util.UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate adminJdbc = new JdbcTemplate(admin);
        adminJdbc.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        DriverManagerDataSource source = new DriverManagerDataSource(url.substring(0, url.lastIndexOf('/') + 1) + schema,
                System.getenv("ASTERIA_TEST_MYSQL_USER"), System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
        try {
            Flyway.configure().dataSource(source).load().migrate();
            JdbcTemplate jdbc = new JdbcTemplate(source);
            jdbc.update("DELETE FROM ast_bucket_transfers");
            jdbc.update("DELETE FROM ast_buckets");
            JdbcBucketStore store = new JdbcBucketStore(source);
            java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newFixedThreadPool(2);
            try {
                java.util.concurrent.Future<?> first = executor.submit(() -> store.initialize(64, List.of("b", "a", "a")));
                java.util.concurrent.Future<?> second = executor.submit(() -> new JdbcBucketStore(source).initialize(64, List.of("a", "b")));
                first.get(10, java.util.concurrent.TimeUnit.SECONDS);
                second.get(10, java.util.concurrent.TimeUnit.SECONDS);
            } finally {
                executor.shutdownNow();
            }
            assertEquals("a", store.getBucket(0).getOwnerBrokerId());
            assertEquals("b", store.getBucket(1).getOwnerBrokerId());
            store.initialize(64, List.of("b", "a"));
            assertThrows(IllegalStateException.class, () -> store.initialize(63, List.of("a", "b")));
            Instant now = Instant.now();
            store.registerBroker("a", "http://a", now);
            store.registerBroker("b", "http://b", now);
            BucketTransferData transfer = store.requestTransfer(0, "b", now);
            assertEquals("DRAINING", store.getBucket(0).getState());
            store.advanceTransfers("b", now, bucket -> true);
            assertEquals("a", store.getBucket(0).getOwnerBrokerId());
            store.advanceTransfers("a", now, bucket -> false);
            assertEquals("LOCAL_ACTIVITY", store.getTransfer(transfer.getId()).getBlockedReason());
            store.advanceTransfers("a", now, bucket -> true);
            assertEquals("b", store.getBucket(0).getOwnerBrokerId());
            assertEquals("COMPLETED", store.getTransfer(transfer.getId()).getStatus());
            assertThrows(IllegalStateException.class, () -> store.cancelTransfer(transfer.getId(), now));
            BucketTransferData cancelled = store.requestTransfer(2, "b", now);
            store.cancelTransfer(cancelled.getId(), now);
            assertEquals("ACTIVE", store.getBucket(2).getState());
            BucketTransferData stale = store.requestTransfer(4, "b", now);
            store.heartbeat("b", now.plusSeconds(11));
            store.refreshTransferBlocks("b", now.plusSeconds(11));
            assertEquals("SOURCE_OFFLINE", store.getTransfer(stale.getId()).getBlockedReason());
            store.heartbeat("a", now);
            store.heartbeat("b", now);
            store.cancelTransfer(stale.getId(), now);
            BucketTransferData targetOffline = store.requestTransfer(8, "b", now);
            store.offline("b", now);
            store.refreshTransferBlocks("a", now);
            assertEquals("TARGET_OFFLINE", store.getTransfer(targetOffline.getId()).getBlockedReason());
            assertEquals("a", store.getBucket(8).getOwnerBrokerId());
            store.cancelTransfer(targetOffline.getId(), now);
            store.heartbeat("b", now);
            BucketTransferData blocked = store.requestTransfer(6, "b", now);
            jdbc.update("INSERT INTO ast_triggers(id,name,enabled,created_at_ms,updated_at_ms) VALUES('bucket-test-trigger','bucket',true,0,0)");
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) VALUES('bucket-test-trigger',1,'{}',0)");
            jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,bucket_id,broker_id) VALUES('bucket-test-run','bucket-test-trigger',1,'UNKNOWN',0,6,'a')");
            try {
                store.advanceTransfers("a", now, bucket -> true);
                assertEquals("UNKNOWN", store.getTransfer(blocked.getId()).getBlockedReason());
                assertEquals("a", store.getBucket(6).getOwnerBrokerId());
                jdbc.update("UPDATE ast_runs SET status='SUCCESS' WHERE id='bucket-test-run'");
                jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('bucket-test-job','bucket-test-run','SUCCESS')");
                jdbc.update("INSERT INTO ast_tasks(id,job_id,execution_id,status,created_at_ms,updated_at_ms) "
                        + "VALUES('bucket-test-task','bucket-test-job',?,'UNKNOWN',0,0)", UUID.randomUUID().toString());
                store.advanceTransfers("a", now, bucket -> true);
                assertEquals("UNKNOWN", store.getTransfer(blocked.getId()).getBlockedReason());
                jdbc.update("UPDATE ast_tasks SET status='SUCCESS' WHERE id='bucket-test-task'");
                store.advanceTransfers("a", now, bucket -> true);
                assertEquals("b", store.getBucket(6).getOwnerBrokerId());
            } finally {
                jdbc.update("DELETE FROM ast_tasks WHERE id='bucket-test-task'");
                jdbc.update("DELETE FROM ast_jobs WHERE id='bucket-test-job'");
                jdbc.update("DELETE FROM ast_runs WHERE id='bucket-test-run'");
                jdbc.update("DELETE FROM ast_trigger_revisions WHERE trigger_id='bucket-test-trigger'");
                jdbc.update("DELETE FROM ast_triggers WHERE id='bucket-test-trigger'");
            }
            BucketTransferData concurrent = store.requestTransfer(10, "b", now);
            jdbc.update("INSERT INTO ast_triggers(id,name,enabled,created_at_ms,updated_at_ms) VALUES('race-trigger','race',true,0,0)");
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) VALUES('race-trigger',1,'{}',0)");
            java.util.concurrent.ExecutorService transferExecutor = java.util.concurrent.Executors.newSingleThreadExecutor();
            java.util.concurrent.atomic.AtomicReference<java.util.concurrent.Future<?>> advance = new java.util.concurrent.atomic.AtomicReference<>();
            try {
                org.springframework.transaction.support.TransactionTemplate rootTransaction = new org.springframework.transaction.support.TransactionTemplate(
                        new org.springframework.jdbc.datasource.DataSourceTransactionManager(source));
                rootTransaction.executeWithoutResult(status -> {
                    jdbc.queryForObject("SELECT id FROM ast_buckets WHERE id=10 FOR SHARE", Integer.class);
                    jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,bucket_id,broker_id) VALUES('race-run','race-trigger',1,'RUNNING',0,10,'a')");
                    advance.set(transferExecutor.submit(() -> store.advanceTransfers("a", now, bucket -> true)));
                    assertThrows(java.util.concurrent.TimeoutException.class,
                            () -> advance.get().get(300, java.util.concurrent.TimeUnit.MILLISECONDS));
                });
                advance.get().get(10, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals("DRAINING", store.getTransfer(concurrent.getId()).getStatus());
                assertEquals("DATABASE_ACTIVITY", store.getTransfer(concurrent.getId()).getBlockedReason());
                assertEquals("a", store.getBucket(10).getOwnerBrokerId());
            } finally {
                transferExecutor.shutdownNow();
                jdbc.update("DELETE FROM ast_runs WHERE id='race-run'");
                jdbc.update("DELETE FROM ast_trigger_revisions WHERE trigger_id='race-trigger'");
                jdbc.update("DELETE FROM ast_triggers WHERE id='race-trigger'");
            }
            try (BrokerIdentityLock lock = new BrokerIdentityLock(source, "a")) {
                assertTrue(lock.isValid());
                assertThrows(IllegalStateException.class, () -> new BrokerIdentityLock(source, "a"));
            }
            try (BrokerIdentityLock next = new BrokerIdentityLock(source, "a")) {
                assertTrue(next.isValid());
            }
            assertEquals("b", store.getBucket(0).getOwnerBrokerId());
            store.initialize(64, List.of("b", "a"));
            assertEquals("b", store.getBucket(0).getOwnerBrokerId(), "Restart must preserve transferred ownership");
            jdbc.update("DELETE FROM ast_buckets WHERE id=63");
            assertThrows(IllegalStateException.class, () -> store.initialize(64, List.of("a", "b")),
                    "A damaged ownership map must not silently be reassigned");
        } finally {
            adminJdbc.execute("DROP DATABASE " + schema);
        }
    }
}
