package dev.asteria.storage;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.junit.jupiter.api.Assertions.*;

class RebalanceCoordinatorConcurrencyIT {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void planMutationRollsBackWhenCoordinatorExpiresBeforeCompletion(boolean establishedMembership) throws Exception {
        try (FailoverTestSchema schema = new FailoverTestSchema("19");
             RebalanceJdbcBarrier barrier = new RebalanceJdbcBarrier(schema.source)) {
            JdbcBucketStore buckets = new JdbcBucketStore(barrier);
            buckets.initialize(64, List.of("a", "b"));
            try (BrokerSession a = buckets.openSession("a", "a");
                 BrokerSession b = buckets.openSession("b", "b");
                 BrokerSession c = buckets.openSession("c", "c")) {
                JdbcRebalanceStore control = prepare(schema, barrier, a, b, c);
                if (establishedMembership) {
                    assertTrue(control.refreshPlan(a, 1, Duration.ofSeconds(30)));
                    schema.jdbc.update("UPDATE ast_rebalance_control SET stable_since_ms=" + FailoverTestSchema.NOW + "-30001");
                }
                schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=" + FailoverTestSchema.NOW + "+1200");
                var before = schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_control");
                var history = schema.jdbc.queryForList("SELECT * FROM ast_rebalance_intents");
                barrier.arm(establishedMembership ? "UPDATE ast_rebalance_control SET plan_generation"
                        : "UPDATE ast_rebalance_control SET membership_signature", false);
                var executor = Executors.newSingleThreadExecutor();
                try {
                    var result = executor.submit(() -> control.refreshPlan(a, 1, Duration.ofSeconds(30)));
                    barrier.awaitReached();
                    awaitDatabaseTime(schema, ((Number) before.get("lease_expire_at_ms")).longValue());
                    barrier.close();
                    assertFalse(result.get(10, TimeUnit.SECONDS));
                    assertEquals(before, schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_control"));
                    assertEquals(history, schema.jdbc.queryForList("SELECT * FROM ast_rebalance_intents"));
                    assertEquals(2, control.acquireLease(b, Duration.ofSeconds(30)).getCoordinationEpoch());
                } finally {
                    barrier.close();
                    executor.shutdownNow();
                    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
                }
            }
        }
    }

    @Test
    void renewalCannotReviveTermThatExpiresBeforeItsUpdate() throws Exception {
        try (FailoverTestSchema schema = new FailoverTestSchema("19");
             RebalanceJdbcBarrier barrier = new RebalanceJdbcBarrier(schema.source)) {
            JdbcBucketStore buckets = new JdbcBucketStore(barrier);
            try (BrokerSession a = buckets.openSession("a", "a")) {
                JdbcRebalanceStore control = new JdbcRebalanceStore(barrier);
                control.setReady(a, true);
                assertNotNull(control.acquireLease(a, Duration.ofSeconds(30)));
                schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=" + FailoverTestSchema.NOW + "+1200");
                long expiry = control.currentLease().getExpiresAt().toEpochMilli();
                barrier.arm("UPDATE ast_rebalance_control SET lease_expire_at_ms", true);
                var executor = Executors.newSingleThreadExecutor();
                try {
                    var result = executor.submit(() -> control.renewLease(a, 1, Duration.ofSeconds(30)));
                    barrier.awaitReached();
                    awaitDatabaseTime(schema, expiry);
                    barrier.close();
                    assertFalse(result.get(10, TimeUnit.SECONDS));
                    assertEquals(expiry, control.currentLease().getExpiresAt().toEpochMilli());
                    assertEquals(2, control.acquireLease(a, Duration.ofSeconds(30)).getCoordinationEpoch());
                } finally {
                    barrier.close();
                    executor.shutdownNow();
                    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
                }
            }
        }
    }

    @Test
    void planningSharedMemberSnapshotAllowsGuardedWritesButExcludesMemberMutations() throws Exception {
        try (FailoverTestSchema schema = new FailoverTestSchema("19");
             RebalanceJdbcBarrier barrier = new RebalanceJdbcBarrier(schema.source)) {
            JdbcBucketStore buckets = new JdbcBucketStore(barrier);
            buckets.initialize(64, List.of("a", "b"));
            try (BrokerSession a = buckets.openSession("a", "a");
                 BrokerSession b = buckets.openSession("b", "b");
                 BrokerSession c = buckets.openSession("c", "c")) {
                JdbcRebalanceStore control = prepare(schema, barrier, a, b, c);
                barrier.arm("SELECT * FROM ast_brokers ORDER BY id", false);
                var executor = Executors.newFixedThreadPool(3);
                try {
                    var planning = executor.submit(() -> control.refreshPlan(a, 1, Duration.ofSeconds(30)));
                    barrier.awaitReached();
                    var dataWrite = executor.submit(() -> {
                        BucketWriteScope scope = new BucketWriteScope(1, "b", b.getInstanceId(), 1);
                        BucketAuthorization authorization = new BucketAuthorization() {
                            public Optional<BucketWriteScope> currentScope(int bucketId) {
                                return Optional.of(scope);
                            }

                            public boolean isCurrent(BucketWriteScope candidate) {
                                return scope.sameGrant(candidate);
                            }
                        };
                        BucketWriteGuard guard = new BucketWriteGuard(barrier, b, authorization);
                        new TransactionTemplate(new DataSourceTransactionManager(barrier)).executeWithoutResult(status -> {
                            guard.lock(scope, true);
                            new JdbcTemplate(barrier).update("UPDATE ast_buckets SET updated_at_ms=updated_at_ms+1 WHERE id=1");
                            guard.beforeCommit(scope, true);
                        });
                    });
                    assertDoesNotThrow(() -> dataWrite.get(2, TimeUnit.SECONDS), "Read-only planning must not exclude guarded data writes");
                    var membershipWrite = executor.submit(() -> control.setReady(b, false));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    int waiting;
                    do {
                        waiting = schema.jdbc.queryForObject("""
                            SELECT COUNT(*) FROM performance_schema.data_lock_waits w
                            JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
                            WHERE l.OBJECT_SCHEMA=DATABASE() AND l.OBJECT_NAME='ast_brokers'
                            """, Integer.class);
                        if (waiting == 0) {
                            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                        }
                    } while (waiting == 0 && System.nanoTime() < deadline);
                    assertTrue(waiting > 0, "The actual member mutation must be waiting for the shared snapshot lock");
                    assertFalse(membershipWrite.isDone());
                    barrier.close();
                    assertTrue(planning.get(10, TimeUnit.SECONDS));
                    membershipWrite.get(10, TimeUnit.SECONDS);
                    assertFalse(schema.jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id='b'", Boolean.class));
                } finally {
                    barrier.close();
                    executor.shutdownNow();
                    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
                }
            }
        }
    }

    private JdbcRebalanceStore prepare(FailoverTestSchema schema, RebalanceJdbcBarrier source,
                                       BrokerSession a, BrokerSession b, BrokerSession c) {
        JdbcRebalanceStore control = new JdbcRebalanceStore(source);
        for (BrokerSession member : List.of(a, b, c)) {
            control.setReady(member, true);
            schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=?,lease_expire_at_ms=" + FailoverTestSchema.NOW
                    + "+30000 WHERE owner_broker_id=?", member.getInstanceId(), member.getBrokerId());
        }
        assertNotNull(control.acquireLease(a, Duration.ofSeconds(30)));
        return control;
    }

    private void awaitDatabaseTime(FailoverTestSchema schema, long expiry) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (schema.now() <= expiry && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        assertTrue(schema.now() > expiry, "The real database clock must pass the original expiry");
    }
}
