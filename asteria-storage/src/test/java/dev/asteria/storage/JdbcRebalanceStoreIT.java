package dev.asteria.storage;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class JdbcRebalanceStoreIT {
    @Test
    void simultaneousCoordinatorsUseOneDatabaseLeaseAndExpiredTermCannotRenew() throws Exception {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            try (BrokerSession a = buckets.openSession("a", "http://a");
                 BrokerSession b = buckets.openSession("b", "http://b")) {
                JdbcRebalanceStore control = new JdbcRebalanceStore(schema.source);
                control.setReady(a, true);
                control.setReady(b, true);
                CyclicBarrier barrier = new CyclicBarrier(2);
                var executor = Executors.newFixedThreadPool(2);
                try {
                    var first = executor.submit(() -> { barrier.await(); return acquire(control, a); });
                    var second = executor.submit(() -> { barrier.await(); return acquire(control, b); });
                    RebalanceLease firstLease = first.get(10, TimeUnit.SECONDS);
                    RebalanceLease secondLease = second.get(10, TimeUnit.SECONDS);
                    assertEquals(1, (firstLease == null ? 0 : 1) + (secondLease == null ? 0 : 1));
                    assertEquals(1L, epoch(schema));
                    BrokerSession owner = firstLease == null ? b : a;
                    BrokerSession next = firstLease == null ? a : b;
                    schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=0");
                    assertFalse(control.renewLease(owner, 1L, Duration.ofSeconds(30)));
                    assertNotNull(acquire(control, next));
                    assertEquals(2L, epoch(schema));
                    assertFalse(control.renewLease(owner, 1L, Duration.ofSeconds(30)));
                } finally {
                    executor.shutdownNow();
                    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
                }
            }
        }
    }

    @Test
    void stableMembershipCreatesMinimalPersistentIntentsAndLeadershipChangeDoesNotResetThem() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            buckets.initialize(64, List.of("a", "b"));
            try (BrokerSession a = buckets.openSession("a", "http://a");
                 BrokerSession b = buckets.openSession("b", "http://b");
                 BrokerSession c = buckets.openSession("c", "http://c")) {
                JdbcRebalanceStore control = new JdbcRebalanceStore(schema.source);
                for (BrokerSession member : List.of(a, b, c)) {
                    control.setReady(member, true);
                    schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=?,lease_expire_at_ms=" + FailoverTestSchema.NOW + "+30000 WHERE owner_broker_id=?", member.getInstanceId(), member.getBrokerId());
                }
                assertNotNull(acquire(control, a));
                refresh(control, a, 1);
                assertEquals(0, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_intents", Integer.class));
                schema.jdbc.update("UPDATE ast_rebalance_control SET stable_since_ms=" + FailoverTestSchema.NOW + "-30001");
                refresh(control, a, 1);
                assertEquals(21, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='QUEUED'", Integer.class));
                schema.jdbc.update("UPDATE ast_rebalance_intents SET attempt_count=2");
                var intents = schema.jdbc.queryForList("SELECT * FROM ast_rebalance_intents ORDER BY bucket_id");
                schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=0");
                assertNotNull(acquire(control, b));
                refresh(control, b, 2);
                assertEquals(intents, schema.jdbc.queryForList("SELECT * FROM ast_rebalance_intents ORDER BY bucket_id"));
                assertEquals(1L, schema.jdbc.queryForObject("SELECT plan_generation FROM ast_rebalance_control", Long.class));
            }
        }
    }

    @Test
    void retirementIsIdempotentAndHeartbeatCannotReadmitUntilExplicitCancel() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            try (BrokerSession session = buckets.openSession("a", "http://a")) {
                JdbcRebalanceStore control = new JdbcRebalanceStore(schema.source);
                control.setReady(session, true);
                control.requestDrain(session);
                var first = schema.jdbc.queryForMap("SELECT drain_requested,drain_requested_at_ms FROM ast_brokers WHERE id='a'");
                control.requestDrain(session);
                assertEquals(first, schema.jdbc.queryForMap("SELECT drain_requested,drain_requested_at_ms FROM ast_brokers WHERE id='a'"));
                control.setReady(session, true);
                buckets.heartbeat(session);
                assertFalse(schema.jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id='a'", Boolean.class));
                control.cancelDrain(session, true);
                assertFalse(schema.jdbc.queryForObject("SELECT drain_requested FROM ast_brokers WHERE id='a'", Boolean.class));
                assertTrue(schema.jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id='a'", Boolean.class));
            }
        }
    }

    private long epoch(FailoverTestSchema schema) {
        return schema.jdbc.queryForObject("SELECT coordination_epoch FROM ast_rebalance_control", Long.class);
    }

    @Test
    void expiredPendingGrantCannotConsumeTargetQuota() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            buckets.initialize(64, List.of("a", "b"));
            try (BrokerSession a = buckets.openSession("a", "a");
                 BrokerSession b = buckets.openSession("b", "b");
                 BrokerSession c = buckets.openSession("c", "c")) {
                JdbcRebalanceStore control = planned(schema, a, b, c);
                RebalanceIntent expired = control.intents().get(0);
                schema.expire(expired.getBucketId());
                refresh(control, a, 1);
                assertEquals("CANCELLED", control.intents().stream()
                        .filter(intent -> intent.getId().equals(expired.getId())).findFirst().orElseThrow().getStatus());
                assertEquals(21, control.intents().stream().filter(intent -> "QUEUED".equals(intent.getStatus())).count(),
                        "The planner must use a different eligible Bucket to fill the target quota");
            }
        }
    }

    @Test
    void staleCoordinatorCannotMutatePlanAndTombstonesSelectOtherBuckets() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            buckets.initialize(64, List.of("a", "b"));
            try (BrokerSession a = buckets.openSession("a", "a");
                 BrokerSession b = buckets.openSession("b", "b");
                 BrokerSession c = buckets.openSession("c", "c")) {
                JdbcRebalanceStore control = planned(schema, a, b, c);
                var before = schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_control");
                assertFalse(control.refreshPlan(b, 1, Duration.ofSeconds(30)));
                assertFalse(control.refreshPlan(a, 2, Duration.ofSeconds(30)));
                assertEquals(before, schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_control"));
                List<RebalanceIntent> original = control.intents();
                schema.jdbc.update("UPDATE ast_rebalance_intents SET status='CANCELLED',attempt_count=2 WHERE id=?", original.get(0).getId());
                schema.jdbc.update("UPDATE ast_rebalance_intents SET status='FAILED',attempt_count=3 WHERE id=?", original.get(1).getId());
                refresh(control, a, 1);
                assertEquals(23, control.intents().size());
                assertEquals(21, control.intents().stream().filter(intent -> "QUEUED".equals(intent.getStatus())).count());
                assertEquals(2, control.intents().stream().filter(intent -> intent.getId().equals(original.get(0).getId()))
                        .findFirst().orElseThrow().getAttemptCount());
                assertEquals(1, schema.jdbc.queryForObject("SELECT plan_generation FROM ast_rebalance_control", Integer.class));
                assertTrue(control.renewLease(a, 1, Duration.ofSeconds(30)));
                assertEquals(a.getInstanceId(), control.currentLease().getInstanceId());
                schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=0");
                before = schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_control");
                assertFalse(control.refreshPlan(a, 1, Duration.ofSeconds(30)));
                assertEquals(before, schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_control"));
            }
        }
    }

    @Test
    void readinessHealthAndRetirementChangesRestartStabilityAndCancelOldQueuedPlan() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            buckets.initialize(64, List.of("a", "b"));
            try (BrokerSession a = buckets.openSession("a", "a");
                 BrokerSession b = buckets.openSession("b", "b");
                 BrokerSession c = buckets.openSession("c", "c")) {
                JdbcRebalanceStore control = planned(schema, a, b, c);
                String signature = schema.jdbc.queryForObject("SELECT membership_signature FROM ast_rebalance_control", String.class);
                control.requestDrain(c);
                refresh(control, a, 1);
                assertNotEquals(signature, schema.jdbc.queryForObject("SELECT membership_signature FROM ast_rebalance_control", String.class));
                assertEquals(21, control.intents().stream().filter(intent -> "CANCELLED".equals(intent.getStatus())).count());
                assertEquals(1L, schema.jdbc.queryForObject("SELECT plan_generation FROM ast_rebalance_control", Long.class));
                control.cancelDrain(c, true);
                schema.jdbc.update("UPDATE ast_brokers SET heartbeat_at_ms=0 WHERE id='c'");
                refresh(control, a, 1);
                schema.jdbc.update("UPDATE ast_rebalance_control SET stable_since_ms=" + FailoverTestSchema.NOW + "-30001");
                refresh(control, a, 1);
                assertEquals(0, control.intents().stream().filter(intent -> "QUEUED".equals(intent.getStatus())).count());
                assertNull(acquire(control, c), "A stale heartbeat cannot acquire coordination");
                buckets.heartbeat(c);
                control.setReady(c, false);
                assertNull(acquire(control, c), "Application readiness is independent of heartbeat");
            }
        }
    }

    private JdbcRebalanceStore planned(FailoverTestSchema schema, BrokerSession a, BrokerSession b, BrokerSession c) {
        JdbcRebalanceStore control = new JdbcRebalanceStore(schema.source);
        for (BrokerSession member : List.of(a, b, c)) {
            control.setReady(member, true);
            schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=?,lease_expire_at_ms=" + FailoverTestSchema.NOW
                    + "+30000 WHERE owner_broker_id=?", member.getInstanceId(), member.getBrokerId());
        }
        assertNotNull(acquire(control, a));
        refresh(control, a, 1);
        schema.jdbc.update("UPDATE ast_rebalance_control SET stable_since_ms=" + FailoverTestSchema.NOW + "-30001");
        refresh(control, a, 1);
        assertEquals(21, control.intents().size());
        return control;
    }

    @ParameterizedTest
    @ValueSource(strings = {"RECOVERING", "WRONG_BUCKET_SESSION", "STALE_SOURCE_HEARTBEAT", "WRONG_CURRENT_SESSION", "MANUAL", "AUTO_DRAINING", "UNRELATED_AUTO_DRAINING"})
    void pendingQuotaRequiresStatusSensitiveCoherentSourceGrant(String scenario) {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            buckets.initialize(64, List.of("a", "b"));
            try (BrokerSession a = buckets.openSession("a", "a");
                 BrokerSession b = buckets.openSession("b", "b");
                 BrokerSession c = buckets.openSession("c", "c")) {
                JdbcRebalanceStore control = planned(schema, a, b, c);
                RebalanceIntent selected = control.intents().stream().filter(intent -> "b".equals(intent.getSourceBrokerId()))
                        .findFirst().orElseThrow();
                int bucket = selected.getBucketId();
                if ("RECOVERING".equals(scenario)) {
                    schema.jdbc.update("UPDATE ast_buckets SET state='RECOVERING' WHERE id=?", bucket);
                } else if ("WRONG_BUCKET_SESSION".equals(scenario)) {
                    schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=? WHERE id=?", java.util.UUID.randomUUID().toString(), bucket);
                } else if ("WRONG_CURRENT_SESSION".equals(scenario)) {
                    schema.jdbc.update("UPDATE ast_brokers SET instance_id=? WHERE id='b'", java.util.UUID.randomUUID().toString());
                } else if ("STALE_SOURCE_HEARTBEAT".equals(scenario)) {
                    schema.jdbc.update("UPDATE ast_brokers SET heartbeat_at_ms=0 WHERE id='b'");
                } else {
                    boolean automatic = !"MANUAL".equals(scenario);
                    schema.jdbc.update("""
                            INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,
                                created_at_ms,source_epoch,origin,intent_id)
                            VALUES('transfer',?,'b','c','DRAINING',1,1,?,?)
                            """, bucket, automatic ? "AUTO" : "MANUAL",
                            automatic ? ("UNRELATED_AUTO_DRAINING".equals(scenario) ? "different-intent" : selected.getId()) : null);
                    schema.jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id='transfer' WHERE id=?", bucket);
                    if (automatic) {
                        schema.jdbc.update("UPDATE ast_rebalance_intents SET status='DRAINING',transfer_id='transfer' WHERE id=?", selected.getId());
                    }
                }
                refresh(control, a, 1);
                RebalanceIntent updated = control.intents().stream().filter(intent -> selected.getId().equals(intent.getId()))
                        .findFirst().orElseThrow();
                if ("AUTO_DRAINING".equals(scenario)) {
                    assertEquals("DRAINING", updated.getStatus());
                    assertNull(updated.getBlockedReason());
                    assertEquals(21, control.intents().size(), "A coherent started intent counts at its target exactly once");
                } else if ("UNRELATED_AUTO_DRAINING".equals(scenario)) {
                    assertEquals("DRAINING", updated.getStatus(), "Only its source may safely cancel started work");
                    assertEquals("OBSOLETE_PLAN", updated.getBlockedReason());
                    assertEquals(21, control.intents().stream().filter(intent -> "QUEUED".equals(intent.getStatus())).count());
                } else {
                    assertEquals("CANCELLED", updated.getStatus());
                    if (!"STALE_SOURCE_HEARTBEAT".equals(scenario) && !"WRONG_CURRENT_SESSION".equals(scenario)) {
                        assertEquals(21, control.intents().stream().filter(intent -> "QUEUED".equals(intent.getStatus())).count());
                    }
                }
            }
        }
    }

    private RebalanceLease acquire(JdbcRebalanceStore store, BrokerSession session) {
        return store.acquireLease(session, Duration.ofSeconds(30));
    }

    private void refresh(JdbcRebalanceStore store, BrokerSession session, long epoch) {
        assertTrue(store.refreshPlan(session, epoch, Duration.ofSeconds(30)));
    }
}
