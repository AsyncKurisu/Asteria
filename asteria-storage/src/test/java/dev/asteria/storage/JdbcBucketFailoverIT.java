package dev.asteria.storage;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class JdbcBucketFailoverIT {
    @Test
    void terminalParentsCannotHideUnfinishedChildrenDuringActivation() {
        for (String corrupt : List.of("UPDATE ast_jobs SET status='RUNNING'", "UPDATE ast_tasks SET status='READY'",
                "UPDATE ast_tasks SET status='UNKNOWN'", "UPDATE ast_task_attempts SET status='RUNNING'")) {
            // Current runtime Session APIs require the current migration schema.
            try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
                JdbcBucketStore store = new JdbcBucketStore(schema.source);
                store.initialize(64, List.of("a"));
                schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
                schema.terminalHistory();
                schema.jdbc.update(corrupt);
                int bucketId = BucketAssignment.bucketFor("trigger", 64);
                JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(schema.source);
                try (BrokerSession b = store.openSession("b", "b")) {
                    store.setFailoverReady(b, true);
                    schema.expire(bucketId);
                    BucketData grant = repo.tryFailover(repo.getOwnership(bucketId), b).getOwnership();
                    BucketWriteScope scope = new BucketWriteScope(bucketId, "b", b.getInstanceId(), grant.getEpoch());
                    BucketAuthorization authorization = new BucketAuthorization() {
                        @Override
                        public java.util.Optional<BucketWriteScope> currentScope(int id) {
                            return id == bucketId ? java.util.Optional.of(scope) : java.util.Optional.empty();
                        }

                        @Override
                        public boolean isCurrent(BucketWriteScope candidate) {
                            return scope.sameGrant(candidate);
                        }
                    };
                    var before = schema.jdbc.queryForList("SELECT * FROM ast_runs");
                    JdbcTaskStore tasks = new JdbcTaskStore(schema.source, b, authorization, java.time.Duration.ofSeconds(30));
                    assertFalse(tasks.recoverOwnedBucket(scope), corrupt);
                    assertEquals(before, schema.jdbc.queryForList("SELECT * FROM ast_runs"));
                }
            }
        }
    }

    @Test
    void readinessIsExplicitSessionScopedAndHealthUsesDatabaseTime() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore store = new JdbcBucketStore(schema.source);
            JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(schema.source);
            try (BrokerSession a = store.openSession("a", "a")) {
                assertTrue(repo.healthyFailoverMembers().isEmpty());
                store.setFailoverReady(a, true);
                assertEquals(List.of("a"), repo.healthyFailoverMembers().stream().map(BrokerData::getId).toList());
                assertTrue(store.brokers(Instant.EPOCH).get(0).isFailoverReady());
                store.heartbeat(a);
                store.advertise(a, "updated");
                assertTrue(repo.healthyFailoverMembers().get(0).isFailoverReady());
                schema.jdbc.update("UPDATE ast_brokers SET heartbeat_at_ms=" + FailoverTestSchema.NOW + "-10001 WHERE id='a'");
                assertTrue(repo.healthyFailoverMembers().isEmpty());
                store.heartbeat(a);
                a.close();
                assertFalse(schema.jdbc.queryForObject("SELECT failover_ready FROM ast_brokers WHERE id='a'", Boolean.class));
            }
            try (BrokerSession replacement = store.openSession("a", "a")) {
                assertTrue(repo.healthyFailoverMembers().isEmpty());
                store.setFailoverReady(replacement, true);
                store.setFailoverReady(replacement, false);
                assertTrue(repo.healthyFailoverMembers().isEmpty());
            }
        }
    }

    @Test
    void scanIsBoundedOrderedAndClaimsOnlyAnExactExpiredForeignOwner() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore store = new JdbcBucketStore(schema.source);
            store.initialize(64, List.of("a", "b"));
            JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(schema.source);
            try (BrokerSession a = store.openSession("a", "a"); BrokerSession b = store.openSession("b", "b")) {
                schema.expire(0);
                schema.expire(2);
                ExpiredBucketBatch batch = repo.expiredBuckets(-1, 1);
                assertEquals(List.of(0), batch.getBuckets().stream().map(BucketData::getId).toList());
                assertTrue(batch.getDatabaseTime().toEpochMilli() <= schema.now());
                assertThrows(UnsupportedOperationException.class, () -> batch.getBuckets().clear());
                assertEquals(2, repo.expiredBuckets(0, 1).getBuckets().get(0).getId());
                BucketData old = batch.getBuckets().get(0);
                assertFalse(repo.tryFailover(old, b).isApplied());
                store.setFailoverReady(a, true);
                store.setFailoverReady(b, true);
                assertFalse(repo.tryFailover(old, a).isApplied());
                BucketOwnershipResult grant = repo.tryFailover(old, b);
                assertTrue(grant.isApplied());
                assertEquals("RECOVERING", grant.getOwnership().getState());
                assertEquals(old.getEpoch() + 1, grant.getOwnership().getEpoch());
                assertEquals(b.getInstanceId(), grant.getOwnership().getOwnerInstanceId());
                assertFalse(repo.tryFailover(old, b).isApplied());
                var before = schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0");
                assertTrue(repo.confirmFailover(old, b).isApplied());
                assertEquals(before, schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0"));
                schema.expire(0);
                assertFalse(repo.confirmFailover(old, b).isApplied());
            }
        }
    }

    @Test
    void expiredDrainingGrantAtomicallyAbortsItsExactRequestAndClearsTransfer() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore store = new JdbcBucketStore(schema.source);
            store.initialize(64, List.of("a", "b"));
            JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(schema.source);
            try (BrokerSession b = store.openSession("b", "b")) {
                store.setFailoverReady(b, true);
                schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch) "
                        + "VALUES('transfer',0,'a','b','DRAINING',1,1)");
                schema.jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id='transfer' WHERE id=0");
                schema.expire(0);
                BucketData expected = repo.getOwnership(0);
                schema.jdbc.update("UPDATE ast_bucket_transfers SET source_epoch=2 WHERE id='transfer'");
                assertFalse(repo.tryFailover(expected, b).isApplied());
                assertEquals("DRAINING", repo.getOwnership(0).getState());
                schema.jdbc.update("UPDATE ast_bucket_transfers SET source_epoch=1 WHERE id='transfer'");
                long beforeFinish = schema.now();
                assertTrue(repo.tryFailover(expected, b).isApplied());
                assertEquals("ABORTED_FAILOVER", store.getTransfer("transfer").getStatus());
                assertEquals("SOURCE_LEASE_EXPIRED", store.getTransfer("transfer").getBlockedReason());
                assertNotNull(store.getTransfer("transfer").getFinishedAt());
                assertTrue(store.getTransfer("transfer").getFinishedAt().toEpochMilli() >= beforeFinish);
                assertTrue(store.getTransfer("transfer").getFinishedAt().toEpochMilli() <= schema.now());
                assertEquals(1L, schema.jdbc.queryForObject("SELECT source_epoch FROM ast_bucket_transfers WHERE id='transfer'", Long.class));
                assertNull(repo.getOwnership(0).getTransferId());
                assertThrows(RuntimeException.class, () -> store.cancelTransfer("transfer", Instant.now()));
                assertEquals("RECOVERING", repo.getOwnership(0).getState());
                schema.expire(0);
                // The aborted request is terminal for subsequent low-level ownership changes too.
                assertTrue(repo.tryClaimExpired(repo.getOwnership(0), b).isApplied());
            }
        }
    }

    @Test
    void concurrentCandidatesProduceExactlyOneEpochAdvance() throws Exception {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore store = new JdbcBucketStore(schema.source);
            store.initialize(64, List.of("dead"));
            JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(schema.source);
            try (BrokerSession a = store.openSession("a", "a"); BrokerSession b = store.openSession("b", "b");
                 BrokerSession c = store.openSession("c", "c")) {
                store.setFailoverReady(a, true);
                store.setFailoverReady(b, true);
                store.setFailoverReady(c, true);
                schema.expire(0);
                BucketData expected = repo.getOwnership(0);
                CyclicBarrier barrier = new CyclicBarrier(3);
                var executor = Executors.newFixedThreadPool(3);
                try {
                    var attempts = new java.util.ArrayList<java.util.concurrent.Future<BucketOwnershipResult>>();
                    for (BrokerSession candidate : List.of(a, b, c)) {
                        attempts.add(executor.submit(() -> {
                            barrier.await();
                            return repo.tryFailover(expected, candidate);
                        }));
                    }
                    int applied = 0;
                    for (var attempt : attempts) {
                        if (attempt.get(10, TimeUnit.SECONDS).isApplied()) {
                            applied++;
                        }
                    }
                    assertEquals(1, applied, "Three healthy sessions must commit one next epoch for one snapshot");
                    assertEquals(expected.getEpoch() + 1, repo.getOwnership(0).getEpoch());
                } finally {
                    executor.shutdownNow();
                }
            }
        }
    }

    @Test
    void staleMemberAndOverflowCannotMutateOwnership() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore store = new JdbcBucketStore(schema.source);
            store.initialize(64, List.of("dead"));
            JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(schema.source);
            try (BrokerSession b = store.openSession("b", "b")) {
                store.setFailoverReady(b, true);
                schema.expire(0);
                BucketData expected = repo.getOwnership(0);
                schema.jdbc.update("UPDATE ast_brokers SET heartbeat_at_ms=" + FailoverTestSchema.NOW + "-10001 WHERE id='b'");
                assertFalse(repo.tryFailover(expected, b).isApplied());
                assertEquals("dead", repo.getOwnership(0).getOwnerBrokerId());
                store.heartbeat(b);
                schema.jdbc.update("UPDATE ast_buckets SET epoch=? WHERE id=0", Long.MAX_VALUE);
                var before = schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0");
                assertFalse(repo.tryFailover(repo.getOwnership(0), b).isApplied());
                assertEquals(before, schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0"));
                schema.jdbc.update("UPDATE ast_buckets SET epoch=1 WHERE id=0");
                before = schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0");
                JdbcBucketOwnershipRepository huge = new JdbcBucketOwnershipRepository(schema.source,
                        java.time.Duration.ofMillis(Long.MAX_VALUE));
                assertFalse(huge.tryFailover(repo.getOwnership(0), b).isApplied());
                assertEquals(before, schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0"));
            }
        }
    }

    @Test
    void grantExpiredInsideTheTransactionRollsBackOwnershipAndTransferTogether() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore store = new JdbcBucketStore(schema.source);
            store.initialize(64, List.of("a"));
            try (BrokerSession b = store.openSession("b", "b")) {
                store.setFailoverReady(b, true);
                schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch) "
                        + "VALUES('transfer',0,'a','b','DRAINING',1,1)");
                schema.jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id='transfer' WHERE id=0");
                schema.expire(0);
                var beforeBucket = schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0");
                var beforeTransfer = schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE id='transfer'");
                // The database delay puts the newly computed deadline behind the post-update DB clock.
                schema.jdbc.execute("CREATE TRIGGER delay_failover BEFORE UPDATE ON ast_buckets FOR EACH ROW "
                        + "BEGIN IF NEW.owner_broker_id='b' AND OLD.id=0 THEN DO SLEEP(0.05); END IF; END");
                JdbcBucketOwnershipRepository repo = new JdbcBucketOwnershipRepository(schema.source,
                        java.time.Duration.ofMillis(10));
                assertFalse(repo.tryFailover(repo.getOwnership(0), b).isApplied());
                assertEquals(beforeBucket, schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0"));
                assertEquals(beforeTransfer, schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE id='transfer'"));
            }
        }
    }
}
