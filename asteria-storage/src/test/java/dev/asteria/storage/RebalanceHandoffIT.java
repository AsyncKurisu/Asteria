package dev.asteria.storage;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import static org.junit.jupiter.api.Assertions.*;

class RebalanceHandoffIT {
    @Test
    void boundedMaintenanceEventuallyVisitsLaterLegacyTransfers() {
        try (Fixture fixture = new Fixture()) {
            for (int bucket : List.of(0, 2, 4, 6)) {
                fixture.manual(bucket);
            }
            String legacy = java.util.UUID.randomUUID().toString();
            fixture.schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch,origin) "
                            + "VALUES(?,8,'a','b','DRAINING',?,?,'MANUAL')", legacy, fixture.schema.now(),
                    fixture.scopes.get(8).getEpoch());
            fixture.schema.jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id=? WHERE id=8", legacy);
            fixture.buckets.advanceTransfers(fixture.a, Instant.now(), bucket -> bucket == 8, fixture.authorization);
            fixture.buckets.advanceTransfers(fixture.a, Instant.now(), bucket -> bucket == 8, fixture.authorization);
            assertEquals("COMPLETED", fixture.buckets.getTransfer(legacy).getStatus());
            for (int bucket : List.of(0, 2, 4, 6)) {
                assertEquals("DRAINING", fixture.buckets.getBucket(bucket).getState());
            }
        }
    }

    @Test
    void interruptedSourceMaintenanceStopsBeforeNextTransfer() {
        try (Fixture fixture = new Fixture()) {
            BucketTransferData first = fixture.manual(0);
            BucketTransferData second = fixture.manual(2);
            try {
                fixture.buckets.advanceTransfers(fixture.a, Instant.now(), bucket -> {
                    Thread.currentThread().interrupt();
                    return true;
                }, fixture.authorization);
            } finally {
                Thread.interrupted();
            }
            assertEquals("COMPLETED", fixture.buckets.getTransfer(first.getId()).getStatus());
            assertEquals("DRAINING", fixture.buckets.getTransfer(second.getId()).getStatus());
        }
    }

    @Test
    void manualAdmissionRefusesWhenAllFourSlotsAreActuallyDraining() {
        try (Fixture fixture = new Fixture()) {
            for (int bucket : List.of(0, 2, 4, 6)) {
                fixture.manual(bucket);
            }
            assertThrows(IllegalStateException.class, () -> fixture.manual(8));
            assertEquals(4, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
            assertEquals("ACTIVE", fixture.buckets.getBucket(8).getState());
        }
    }

    @Test
    void unconfirmedAttemptCannotBeHiddenByTerminalParents() {
        try (Fixture fixture = new Fixture()) {
            fixture.schema.terminalHistory();
            fixture.schema.jdbc.update("UPDATE ast_runs SET bucket_id=0,owner_epoch=1");
            fixture.schema.jdbc.update("UPDATE ast_task_attempts SET status='RUNNING',finished_at_ms=NULL,authorizing_bucket_epoch=1");
            BucketTransferData transfer = fixture.manual(0);
            fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization);
            assertEquals("DRAINING", fixture.buckets.getTransfer(transfer.getId()).getStatus());
            assertEquals("DATABASE_ACTIVITY", fixture.buckets.getTransfer(transfer.getId()).getBlockedReason());
            fixture.schema.jdbc.update("UPDATE ast_task_attempts SET status='UNKNOWN'");
            fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization);
            assertEquals("UNKNOWN", fixture.buckets.getTransfer(transfer.getId()).getBlockedReason());
        }
    }

    @Test
    void retiringMemberCannotBeSelectedOrTransactionallyClaimFailover() {
        try (Fixture fixture = new Fixture()) {
            fixture.buckets.setFailoverReady(fixture.b, true);
            fixture.control.requestDrain(fixture.b);
            assertFalse(fixture.ownership.healthyFailoverMembers().stream().anyMatch(member -> "b".equals(member.getId())));
            fixture.schema.expire(0);
            assertFalse(fixture.ownership.tryFailover(fixture.buckets.getBucket(0), fixture.b).isApplied());
            assertEquals("a", fixture.buckets.getBucket(0).getOwnerBrokerId());
        }
    }

    @Test
    void startedAutomaticHandoffCompletesIntentEvenAfterCoordinatorLeaseExpires() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=0");
            fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization);
            assertEquals("COMPLETED", fixture.intent(intent.getId()).getStatus());
            BucketData bucket = fixture.buckets.getBucket(intent.getBucketId());
            assertEquals("c", bucket.getOwnerBrokerId());
            assertEquals(fixture.c.getInstanceId(), bucket.getOwnerInstanceId());
            assertEquals(intent.getSourceEpoch() + 1, bucket.getEpoch());
        }
    }

    @Test
    void changedTargetSessionCannotReceiveStartedAutomaticHandoff() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.c.close();
            try (BrokerSession replacement = fixture.buckets.openSession("c", "http://new-c")) {
                fixture.control.setReady(replacement, true);
                fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization);
                assertEquals("DRAINING", fixture.buckets.getBucket(intent.getBucketId()).getState());
                assertEquals("TARGET_SESSION_CHANGED", fixture.buckets.getTransfer(fixture.intent(intent.getId()).getTransferId()).getBlockedReason());
                assertEquals("DRAINING", fixture.intent(intent.getId()).getStatus());
            }
        }
    }

    @Test
    void manualCancellationLeavesAutomaticTombstone() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.buckets.cancelTransfer(fixture.intent(intent.getId()).getTransferId(), Instant.now(),
                    fixture.scopes.get(intent.getBucketId()), fixture.a, fixture.authorization);
            assertEquals("CANCELLED", fixture.intent(intent.getId()).getStatus());
            assertEquals("MANUAL_CANCELLED", fixture.intent(intent.getId()).getBlockedReason());
            assertEquals("ACTIVE", fixture.buckets.getBucket(intent.getBucketId()).getState());
            fixture.control.refreshPlan(fixture.a, 1, Duration.ofSeconds(30));
            assertEquals(1, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE bucket_id=" + intent.getBucketId()));
        }
    }

    @Test
    void failoverAtomicallyAbortsLinkedAutomaticIntent() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.buckets.setFailoverReady(fixture.b, true);
            fixture.schema.expire(intent.getBucketId());
            assertTrue(fixture.ownership.tryFailover(fixture.buckets.getBucket(intent.getBucketId()), fixture.b).isApplied());
            assertEquals("ABORTED_FAILOVER", fixture.intent(intent.getId()).getStatus());
            assertEquals("ABORTED_FAILOVER", fixture.buckets.getTransfer(fixture.intent(intent.getId()).getTransferId()).getStatus());
            assertEquals("RECOVERING", fixture.buckets.getBucket(intent.getBucketId()).getState());
        }
    }

    @Test
    void reservationsAreGloballyBoundedAndPersistBatchPacingAcrossConnections() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            var executor = Executors.newFixedThreadPool(2);
            try {
                CyclicBarrier barrier = new CyclicBarrier(2);
                var first = executor.submit(() -> { barrier.await(); return fixture.reserve(); });
                var second = executor.submit(() -> { barrier.await(); return fixture.reserve(); });
                assertEquals(2, first.get(10, TimeUnit.SECONDS).size() + second.get(10, TimeUnit.SECONDS).size());
                assertEquals(2, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'"));
                assertEquals(0, fixture.reserve().size());
                fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=0");
                assertEquals(2, fixture.reserve().size());
                fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=0");
                assertTrue(fixture.reserve().isEmpty());
                assertEquals(4, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'"));
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void manualPriorityCancelsSameBucketAndPreemptsOnlyUnstartedReservations() {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.reserve();
            fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=0");
            fixture.reserve();
            fixture.manual(62);
            assertEquals(3, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'"));
            RebalanceIntent own = fixture.control.intents().stream().filter(intent -> "READY".equals(intent.getStatus())
                    && "a".equals(intent.getSourceBrokerId())).findFirst().orElseThrow();
            fixture.manual(own.getBucketId());
            assertEquals("CANCELLED", fixture.intent(own.getId()).getStatus());
            assertEquals("MANUAL_PRIORITY", fixture.intent(own.getId()).getBlockedReason());
            fixture.process(ignored -> false);
            assertEquals(2, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
            fixture.manual(0);
            fixture.manual(2);
            assertEquals(4, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
            assertThrows(IllegalStateException.class, () -> fixture.manual(4));
        }
    }

    @Test
    void sourceConsumesOnlyItsOwnGrantAndUsesActualLocalIdle() {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.reserve();
            fixture.process(ignored -> false);
            List<RebalanceIntent> started = fixture.control.intents().stream().filter(intent -> "DRAINING".equals(intent.getStatus())).toList();
            assertEquals(1, started.size());
            RebalanceIntent own = started.get(0);
            assertEquals("a", own.getSourceBrokerId());
            assertEquals("LOCAL_ACTIVITY", own.getBlockedReason());
            assertEquals(1, own.getAttemptCount());
            BucketTransferData transfer = fixture.buckets.getTransfer(own.getTransferId());
            assertEquals("AUTO", transfer.getOrigin());
            assertEquals(own.getId(), transfer.getIntentId());
            assertTrue(fixture.control.intents().stream().anyMatch(intent -> "b".equals(intent.getSourceBrokerId()) && "READY".equals(intent.getStatus())));
            fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=0");
            fixture.process(ignored -> true);
            assertEquals("COMPLETED", fixture.intent(own.getId()).getStatus());
        }
    }

    @Test
    void drainTimeoutHasFinitePersistentRetriesAndCannotRegenerateFailedPeriod() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent first = fixture.started();
            for (int attempt = 1; attempt <= 3; attempt++) {
                RebalanceIntent current = fixture.intent(first.getId());
                fixture.schema.jdbc.update("UPDATE ast_bucket_transfers SET created_at_ms=" + FailoverTestSchema.NOW + "-300001 WHERE id=?", current.getTransferId());
                fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> false, fixture.authorization);
                current = fixture.intent(first.getId());
                assertEquals("ACTIVE", fixture.buckets.getBucket(first.getBucketId()).getState());
                assertEquals(attempt == 3 ? "FAILED" : "RETRY_WAIT", current.getStatus());
                assertEquals(attempt, current.getAttemptCount());
                if (attempt < 3) {
                    assertTrue(current.getNextRetryAtMillis() >= fixture.schema.now());
                    fixture.schema.jdbc.update("UPDATE ast_rebalance_intents SET next_retry_at_ms=0 WHERE id=?", first.getId());
                    fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=0");
                    if (attempt == 1) {
                        fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=0");
                        assertEquals(2, fixture.control.acquireLease(fixture.b, Duration.ofSeconds(30)).getCoordinationEpoch());
                        assertTrue(fixture.control.refreshPlan(fixture.b, 2, Duration.ofSeconds(30)));
                        assertEquals(1, fixture.intent(first.getId()).getAttemptCount());
                    }
                    fixture.reserve();
                    fixture.process(ignored -> false);
                    assertEquals(attempt + 1, fixture.intent(first.getId()).getAttemptCount());
                }
            }
            assertTrue(fixture.control.refreshPlan(fixture.b, 2, Duration.ofSeconds(30)));
            assertEquals(1, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE bucket_id=" + first.getBucketId()));
        }
    }

    @Test
    void obsoleteStartedPlanIsSafelyCancelledByItsSource() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            String transfer = fixture.intent(intent.getId()).getTransferId();
            fixture.control.requestDrain(fixture.c);
            assertTrue(fixture.control.refreshPlan(fixture.a, 1, Duration.ofSeconds(30)));
            fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> false, fixture.authorization);
            assertEquals("CANCELLED", fixture.intent(intent.getId()).getStatus());
            assertEquals("OBSOLETE_PLAN", fixture.intent(intent.getId()).getBlockedReason());
            assertEquals("CANCELLED", fixture.buckets.getTransfer(transfer).getStatus());
            assertEquals("a", fixture.buckets.getBucket(intent.getBucketId()).getOwnerBrokerId());
            assertEquals(intent.getSourceEpoch(), fixture.buckets.getBucket(intent.getBucketId()).getEpoch());
            assertEquals("ACTIVE", fixture.buckets.getBucket(intent.getBucketId()).getState());
        }
    }

    @Test
    void handoffRollbackPreservesAllThreeRowsAndCompletionNeverNeedsControlLock() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            String transfer = fixture.intent(intent.getId()).getTransferId();
            Map<String, Object> bucketBefore = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", intent.getBucketId());
            Map<String, Object> intentBefore = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE id=?", intent.getId());
            Map<String, Object> transferBefore = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE id=?", transfer);
            fixture.schema.jdbc.execute("CREATE TRIGGER reject_completed BEFORE UPDATE ON ast_rebalance_intents FOR EACH ROW "
                    + "BEGIN IF NEW.status='COMPLETED' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected intent completion failure'; END IF; END");
            assertThrows(RuntimeException.class, () -> fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization));
            assertEquals(bucketBefore, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", intent.getBucketId()));
            assertEquals(intentBefore, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE id=?", intent.getId()));
            assertEquals(transferBefore, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE id=?", transfer));
            fixture.schema.jdbc.execute("DROP TRIGGER reject_completed");
            var executor = Executors.newSingleThreadExecutor();
            try (var connection = fixture.schema.source.getConnection()) {
                connection.setAutoCommit(false);
                try (var statement = connection.createStatement()) {
                    statement.executeQuery("SELECT id FROM ast_rebalance_control WHERE id=1 FOR UPDATE").close();
                }
                var completion = executor.submit(() -> fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization));
                completion.get(5, TimeUnit.SECONDS);
                assertEquals("COMPLETED", fixture.intent(intent.getId()).getStatus());
                connection.rollback();
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void oneFencedBucketDoesNotPreventAnotherBucketFromCompleting() {
        try (Fixture fixture = new Fixture()) {
            BucketTransferData fenced = fixture.manual(0);
            BucketTransferData healthy = fixture.manual(2);
            BucketAuthorization selective = new BucketAuthorization() {
                @Override
                public Optional<BucketWriteScope> currentScope(int id) {
                    return fixture.authorization.currentScope(id);
                }

                @Override
                public boolean isCurrent(BucketWriteScope scope) {
                    return scope.getBucketId() != 0 && fixture.authorization.isCurrent(scope);
                }
            };
            assertThrows(BrokerFencedException.class,
                    () -> fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, selective));
            assertEquals("DRAINING", fixture.buckets.getTransfer(fenced.getId()).getStatus());
            assertEquals("COMPLETED", fixture.buckets.getTransfer(healthy.getId()).getStatus());
        }
    }

    @Test
    void sourceAndManualRaceCannotCreateASecondTransferForOneBucket() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.reserve();
            RebalanceIntent own = fixture.control.intents().stream().filter(intent -> "READY".equals(intent.getStatus())
                    && "a".equals(intent.getSourceBrokerId())).findFirst().orElseThrow();
            var executor = Executors.newFixedThreadPool(2);
            CyclicBarrier barrier = new CyclicBarrier(2);
            try {
                var automatic = executor.submit(() -> {
                    barrier.await();
                    try {
                        fixture.process(ignored -> false);
                        return true;
                    } catch (BrokerFencedException expected) {
                        return false;
                    }
                });
                var manual = executor.submit(() -> {
                    barrier.await();
                    try {
                        fixture.manual(own.getBucketId());
                        return true;
                    } catch (BrokerFencedException expected) {
                        return false;
                    }
                });
                assertTrue(automatic.get(10, TimeUnit.SECONDS) | manual.get(10, TimeUnit.SECONDS));
                assertEquals(1, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE bucket_id=" + own.getBucketId()));
                assertEquals("DRAINING", fixture.buckets.getBucket(own.getBucketId()).getState());
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void changedExpectedSourceGrantCannotCompleteAnAutomaticIntent() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.schema.jdbc.update("UPDATE ast_rebalance_intents SET source_instance_id='stale-source' WHERE id=?", intent.getId());
            Map<String, Object> before = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", intent.getBucketId());
            assertThrows(BrokerFencedException.class,
                    () -> fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization));
            assertEquals(before, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", intent.getBucketId()));
            assertEquals("DRAINING", fixture.intent(intent.getId()).getStatus());
        }
    }

    @Test
    void smallerLimitCannotPreemptReadyAndExceedAlreadyDrainingCapacity() {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.reserve();
            fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=0");
            fixture.reserve();
            fixture.manual(0);
            fixture.manual(2);
            assertEquals(2, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
            JdbcBucketStore smaller = new JdbcBucketStore(fixture.schema.source, Duration.ofSeconds(30),
                    new RebalanceMigrationPolicy(2, 1, Duration.ofSeconds(2), Duration.ofMinutes(5), 3, Duration.ofSeconds(5), bound -> 0));
            assertThrows(IllegalStateException.class, () -> smaller.requestTransfer(4, "b", Instant.now(), fixture.scopes.get(4), fixture.a, fixture.authorization));
            assertEquals(2, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
            assertEquals("ACTIVE", fixture.buckets.getBucket(4).getState());
        }
    }

    @Test
    void readyReservationWithAnExistingTransferCannotStartAgain() {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.reserve();
            RebalanceIntent own = fixture.ownReady();
            fixture.schema.jdbc.update("UPDATE ast_rebalance_intents SET transfer_id='unexpected-transfer' WHERE id=?", own.getId());
            assertThrows(IllegalStateException.class, () -> fixture.process(ignored -> false));
            assertEquals("READY", fixture.intent(own.getId()).getStatus());
            assertEquals(0, fixture.intent(own.getId()).getAttemptCount());
            assertEquals("ACTIVE", fixture.buckets.getBucket(own.getBucketId()).getState());
            assertEquals(0, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers"));
        }
    }

    @Test
    void sourceBeginFailureRollsBackReservationAttemptAndBucketTogether() {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.reserve();
            RebalanceIntent own = fixture.ownReady();
            Map<String, Object> before = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", own.getBucketId());
            fixture.schema.jdbc.execute("CREATE TRIGGER reject_auto_start BEFORE INSERT ON ast_bucket_transfers FOR EACH ROW "
                    + "BEGIN IF NEW.origin='AUTO' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected start failure'; END IF; END");
            assertThrows(RuntimeException.class, () -> fixture.process(ignored -> false));
            assertEquals(before, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", own.getBucketId()));
            assertEquals("READY", fixture.intent(own.getId()).getStatus());
            assertEquals(0, fixture.intent(own.getId()).getAttemptCount());
            assertNull(fixture.intent(own.getId()).getTransferId());
            assertEquals(0, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers"));
        }
    }

    @Test
    void sameBrokerRestartSafelyCancelsOldAutomaticHandoffWithoutCompletingIt() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            String transfer = fixture.intent(intent.getId()).getTransferId();
            fixture.a.close();
            fixture.schema.expire(intent.getBucketId());
            try (BrokerSession restarted = fixture.buckets.openSession("a", "http://restarted-a")) {
                BucketOwnershipResult acquired = fixture.ownership.startupAcquire(fixture.buckets.getBucket(intent.getBucketId()), restarted);
                assertTrue(acquired.isApplied());
                BucketData current = acquired.getOwnership();
                fixture.scopes.put(current.getId(), new BucketWriteScope(current.getId(), "a", restarted.getInstanceId(), current.getEpoch()));
                fixture.buckets.advanceTransfers(restarted, Instant.now(), ignored -> false, fixture.authorization);
                assertEquals("CANCELLED", fixture.intent(intent.getId()).getStatus());
                assertEquals("OBSOLETE_SOURCE_GRANT", fixture.intent(intent.getId()).getBlockedReason());
                assertEquals(1, fixture.intent(intent.getId()).getAttemptCount());
                assertEquals("CANCELLED", fixture.buckets.getTransfer(transfer).getStatus());
                BucketData after = fixture.buckets.getBucket(current.getId());
                assertEquals("ACTIVE", after.getState());
                assertEquals("a", after.getOwnerBrokerId());
                assertEquals(restarted.getInstanceId(), after.getOwnerInstanceId());
                assertEquals(current.getEpoch(), after.getEpoch());
                assertNull(after.getTransferId());
            }
        }
    }

    @Test
    void failoverIntentAbortFailureRollsBackOwnershipAndTransfer() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.buckets.setFailoverReady(fixture.b, true);
            fixture.schema.expire(intent.getBucketId());
            Map<String, Object> bucket = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", intent.getBucketId());
            Map<String, Object> transfer = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE intent_id=?", intent.getId());
            Map<String, Object> beforeIntent = fixture.schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE id=?", intent.getId());
            fixture.schema.jdbc.execute("CREATE TRIGGER reject_failover_abort BEFORE UPDATE ON ast_rebalance_intents FOR EACH ROW "
                    + "BEGIN IF NEW.status='ABORTED_FAILOVER' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected abort failure'; END IF; END");
            assertThrows(RuntimeException.class, () -> fixture.ownership.tryFailover(fixture.buckets.getBucket(intent.getBucketId()), fixture.b));
            assertEquals(bucket, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", intent.getBucketId()));
            assertEquals(transfer, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE intent_id=?", intent.getId()));
            assertEquals(beforeIntent, fixture.schema.jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE id=?", intent.getId()));
        }
    }

    @Test
    void failoverCanAbortTheSameAutomaticTransferAfterSourceRestartThenCrash() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            String transfer = fixture.intent(intent.getId()).getTransferId();
            fixture.a.close();
            fixture.schema.expire(intent.getBucketId());
            try (BrokerSession restarted = fixture.buckets.openSession("a", "http://restarted-a")) {
                assertTrue(fixture.ownership.startupAcquire(fixture.buckets.getBucket(intent.getBucketId()), restarted).isApplied());
            }
            fixture.buckets.setFailoverReady(fixture.b, true);
            fixture.schema.expire(intent.getBucketId());
            assertTrue(fixture.ownership.tryFailover(fixture.buckets.getBucket(intent.getBucketId()), fixture.b).isApplied());
            assertEquals("ABORTED_FAILOVER", fixture.intent(intent.getId()).getStatus());
            assertEquals("ABORTED_FAILOVER", fixture.buckets.getTransfer(transfer).getStatus());
            assertEquals("RECOVERING", fixture.buckets.getBucket(intent.getBucketId()).getState());
            assertEquals("b", fixture.buckets.getBucket(intent.getBucketId()).getOwnerBrokerId());
        }
    }

    @Test
    void failoverRejectsIncoherentAutomaticTransferIntentMapping() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.buckets.setFailoverReady(fixture.b, true);
            fixture.schema.expire(intent.getBucketId());
            fixture.schema.jdbc.update("UPDATE ast_bucket_transfers SET intent_id='missing-intent' WHERE bucket_id=?", intent.getBucketId());
            assertFalse(fixture.ownership.tryFailover(fixture.buckets.getBucket(intent.getBucketId()), fixture.b).isApplied());
            assertEquals("a", fixture.buckets.getBucket(intent.getBucketId()).getOwnerBrokerId());
            assertEquals("DRAINING", fixture.intent(intent.getId()).getStatus());
        }
    }

    @Test
    void targetHealthLostBeforeCommitRollsBackCompletedHandoff() {
        try (Fixture fixture = new Fixture()) {
            RebalanceIntent intent = fixture.started();
            fixture.schema.jdbc.execute("CREATE TRIGGER expire_completed_target BEFORE UPDATE ON ast_rebalance_intents FOR EACH ROW "
                    + "BEGIN IF NEW.status='COMPLETED' THEN UPDATE ast_brokers SET heartbeat_at_ms=0 WHERE id=NEW.target_broker_id; END IF; END");
            assertThrows(BrokerFencedException.class,
                    () -> fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization));
            assertEquals("DRAINING", fixture.intent(intent.getId()).getStatus());
            assertEquals("a", fixture.buckets.getBucket(intent.getBucketId()).getOwnerBrokerId());
            assertEquals("DRAINING", fixture.buckets.getTransfer(fixture.intent(intent.getId()).getTransferId()).getStatus());
        }
    }

    @Test
    void unboundAndGuardedManualCompeteWithReservationForLastSlot() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.manual(4);
            fixture.manual(6);
            fixture.manual(8);
            fixture.schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=NULL WHERE id=0");
            var executor = Executors.newFixedThreadPool(3);
            try {
                CyclicBarrier barrier = new CyclicBarrier(3);
                var unbound = executor.submit(() -> {
                    barrier.await();
                    try {
                        fixture.buckets.requestTransfer(0, "b", Instant.now());
                        return true;
                    } catch (IllegalStateException rejected) {
                        return false;
                    }
                });
                var guarded = executor.submit(() -> {
                    barrier.await();
                    try {
                        fixture.manual(2);
                        return true;
                    } catch (IllegalStateException rejected) {
                        return false;
                    }
                });
                var reservation = executor.submit(() -> { barrier.await(); return fixture.reserve(); });
                assertTrue(unbound.get(10, TimeUnit.SECONDS) ^ guarded.get(10, TimeUnit.SECONDS));
                reservation.get(10, TimeUnit.SECONDS);
                assertEquals(4, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
                assertEquals(0, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'"));
                assertThrows(IllegalStateException.class,
                        () -> fixture.buckets.requestTransfer(10, "b", Instant.now()));
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void unboundManualCannotBypassGuardedAdmissionWhileLastSlotIsHeld() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.manual(4);
            fixture.manual(6);
            fixture.manual(8);
            fixture.schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=NULL WHERE id=0");
            CountDownLatch guardedBeforeInsert = new CountDownLatch(1);
            CountDownLatch releaseGuarded = new CountDownLatch(1);
            CountDownLatch unboundStarted = new CountDownLatch(1);
            fixture.barrier.armTransfer(guardedBeforeInsert, releaseGuarded);
            var executor = Executors.newFixedThreadPool(2);
            try {
                var guarded = executor.submit(() -> fixture.manual(2));
                assertTrue(guardedBeforeInsert.await(10, TimeUnit.SECONDS));
                var unbound = executor.submit(() -> {
                    unboundStarted.countDown();
                    try {
                        fixture.buckets.requestTransfer(0, "b", Instant.now());
                        return true;
                    } catch (IllegalStateException rejected) {
                        return false;
                    }
                });
                assertTrue(unboundStarted.await(10, TimeUnit.SECONDS));
                try {
                    unbound.get(1, TimeUnit.SECONDS);
                } catch (java.util.concurrent.TimeoutException expectedWhileControlLocked) {
                    // Fixed admission waits on the guarded transaction's control lock.
                }
                releaseGuarded.countDown();
                guarded.get(10, TimeUnit.SECONDS);
                assertFalse(unbound.get(10, TimeUnit.SECONDS));
                assertEquals(4, fixture.count("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
            } finally {
                releaseGuarded.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void unboundManualPreemptsReadyReservationAndCancelsSameBucketIntent() {
        try (Fixture fixture = new Fixture()) {
            fixture.plan();
            fixture.reserve();
            fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=0");
            fixture.reserve();
            RebalanceIntent own = fixture.ownReady();
            fixture.schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=NULL WHERE id=?", own.getBucketId());
            fixture.buckets.requestTransfer(own.getBucketId(), "b", Instant.now());
            assertEquals("CANCELLED", fixture.intent(own.getId()).getStatus());
            assertEquals(3, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'"));
            fixture.schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=NULL WHERE id=0");
            fixture.buckets.requestTransfer(0, "b", Instant.now());
            assertEquals(2, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'"));
            assertEquals(1, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE blocked_reason='MANUAL_PREEMPTED'"));
        }
    }

    @Test
    void stalePlannerCannotOverwriteFailoverTerminalIntent() throws Exception {
        stalePlannerCannotOverwriteTerminal(false);
    }

    @Test
    void staleDrainingPlannerCannotOverwriteFailoverTerminalReason() throws Exception {
        stalePlannerCannotOverwriteTerminal(true);
    }

    private void stalePlannerCannotOverwriteTerminal(boolean draining) throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            RebalanceIntent intent;
            if (draining) {
                intent = fixture.started();
            } else {
                fixture.plan();
                intent = fixture.control.intents().stream()
                        .filter(candidate -> "a".equals(candidate.getSourceBrokerId())).findFirst().orElseThrow();
            }
            fixture.buckets.setFailoverReady(fixture.b, true);
            fixture.schema.expire(intent.getBucketId());
            CountDownLatch snapshotRead = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            fixture.barrier.arm(snapshotRead, resume);
            JdbcRebalanceStore pausedPlanner = fixture.control;
            var executor = Executors.newSingleThreadExecutor();
            try {
                var planning = executor.submit(() -> pausedPlanner.refreshPlan(fixture.a, 1, Duration.ofSeconds(30)));
                assertTrue(snapshotRead.await(10, TimeUnit.SECONDS));
                assertTrue(fixture.ownership.tryFailover(fixture.buckets.getBucket(intent.getBucketId()), fixture.b).isApplied());
                resume.countDown();
                assertTrue(planning.get(10, TimeUnit.SECONDS));
                assertEquals("ABORTED_FAILOVER", fixture.intent(intent.getId()).getStatus());
                assertEquals("SOURCE_LEASE_EXPIRED", fixture.intent(intent.getId()).getBlockedReason());
            } finally {
                resume.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void grantSwitchBetweenBucketAndIntentSnapshots() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            RebalanceIntent first = fixture.started();
            assertEquals(21, fixture.control.intents().size());
            completeDuringRefresh(fixture, first);
            assertTrue(fixture.control.refreshPlan(fixture.a, 1, Duration.ofSeconds(30)));
            assertEquals(21, fixture.control.intents().size());
            assertEquals(20, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='QUEUED'"));
        }
    }

    @Test
    void consecutiveSnapshotRacesDoNotPreventLaterReservationsOrReplanning() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.plan();
            fixture.reserve();
            RebalanceIntent first = fixture.ownReady();
            fixture.process(ignored -> false);
            completeDuringRefresh(fixture, first);
            fixture.schema.jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=0");
            fixture.reserve();
            RebalanceIntent second = fixture.ownReady();
            fixture.process(ignored -> false);
            assertEquals("DRAINING", fixture.intent(second.getId()).getStatus());
            completeDuringRefresh(fixture, second);
            assertTrue(fixture.control.refreshPlan(fixture.a, 1, Duration.ofSeconds(30)));
            assertEquals(21, fixture.control.intents().size());
            assertEquals(2, fixture.count("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='COMPLETED'"));
            // A fresh membership requires a new layout even with completed history.
            try (BrokerSession fourth = fixture.buckets.openSession("d", "http://d")) {
                fixture.control.setReady(fourth, true);
                fixture.plan();
                assertTrue(fixture.control.intents().stream().anyMatch(intent ->
                        "QUEUED".equals(intent.getStatus()) && "d".equals(intent.getTargetBrokerId())));
            }
        }
    }

    private void completeDuringRefresh(Fixture fixture, RebalanceIntent intent) throws Exception {
        CountDownLatch paused = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        fixture.barrier.armBeforeIntentRead(paused, resume);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var refresh = executor.submit(() -> fixture.control.refreshPlan(fixture.a, 1, Duration.ofSeconds(30)));
            assertTrue(paused.await(10, TimeUnit.SECONDS));
            fixture.buckets.advanceTransfers(fixture.a, Instant.now(), ignored -> true, fixture.authorization);
            RebalanceIntent completed = fixture.intent(intent.getId());
            assertEquals("COMPLETED", completed.getStatus());
            assertEquals("COMPLETED", fixture.buckets.getTransfer(completed.getTransferId()).getStatus());
            BucketData bucket = fixture.buckets.getBucket(intent.getBucketId());
            assertEquals("c", bucket.getOwnerBrokerId());
            assertEquals(intent.getSourceEpoch() + 1, bucket.getEpoch());
            resume.countDown();
            assertTrue(refresh.get(10, TimeUnit.SECONDS));
            assertEquals(21, fixture.control.intents().size(), "Old owner must not consume a retention slot");
        } finally {
            resume.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private static final class SnapshotBarrierDataSource extends DelegatingDataSource {
        private volatile boolean beforeIntentRead;
        private volatile CountDownLatch snapshotRead;
        private volatile CountDownLatch resume;
        private volatile CountDownLatch transferReached;
        private volatile CountDownLatch transferResume;

        private SnapshotBarrierDataSource(javax.sql.DataSource target) {
            super(target);
        }

        private void arm(CountDownLatch snapshotRead, CountDownLatch resume) {
            this.resume = resume;
            this.snapshotRead = snapshotRead;
        }

        private void armBeforeIntentRead(CountDownLatch paused, CountDownLatch resume) {
            arm(paused, resume);
            beforeIntentRead = true;
        }

        private void armTransfer(CountDownLatch transferReached, CountDownLatch transferResume) {
            this.transferResume = transferResume;
            this.transferReached = transferReached;
        }

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = super.getConnection();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        Object result = invoke(connection, method, args);
                        if (transferReached != null && "prepareStatement".equals(method.getName())
                                && args[0] instanceof String sql && sql.startsWith("INSERT INTO ast_bucket_transfers")
                                && sql.contains("source_epoch")) {
                            PreparedStatement statement = (PreparedStatement) result;
                            return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
                                    (p, m, a) -> {
                                        if ("executeUpdate".equals(m.getName())) {
                                            transferReached.countDown();
                                            if (!transferResume.await(10, TimeUnit.SECONDS)) {
                                                throw new SQLException("Transfer barrier timed out");
                                            }
                                        }
                                        return invoke(statement, m, a);
                                    });
                        }
                        if (snapshotRead != null && "prepareStatement".equals(method.getName()) && args[0] instanceof String sql
                                && sql.startsWith("SELECT * FROM ast_rebalance_intents WHERE active_bucket_id")) {
                            PreparedStatement statement = (PreparedStatement) result;
                            return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
                                    (p, m, a) -> {
                                        if (beforeIntentRead && "executeQuery".equals(m.getName())) {
                                            beforeIntentRead = false;
                                            snapshotRead.countDown();
                                            if (!resume.await(10, TimeUnit.SECONDS)) {
                                                throw new SQLException("Intent observation barrier timed out");
                                            }
                                            return invoke(statement, m, a);
                                        }
                                        Object value = invoke(statement, m, a);
                                        if ("executeQuery".equals(m.getName())) {
                                            ResultSet rows = (ResultSet) value;
                                            return Proxy.newProxyInstance(ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class},
                                                    (rp, rm, ra) -> {
                                                        Object row = invoke(rows, rm, ra);
                                                        if ("next".equals(rm.getName()) && Boolean.FALSE.equals(row)) {
                                                            snapshotRead.countDown();
                                                            if (!resume.await(10, TimeUnit.SECONDS)) {
                                                                throw new SQLException("Planner barrier timed out");
                                                            }
                                                        }
                                                        return row;
                                                    });
                                        }
                                        return value;
                                    });
                        }
                        return result;
                    });
        }

        private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final FailoverTestSchema schema = new FailoverTestSchema("19");
        private final SnapshotBarrierDataSource barrier;
        private final JdbcBucketStore buckets;
        private final JdbcBucketOwnershipRepository ownership;
        private final JdbcRebalanceStore control;
        private final BrokerSession a;
        private final BrokerSession b;
        private final BrokerSession c;
        private final Map<Integer, BucketWriteScope> scopes = new HashMap<>();
        private final BucketAuthorization authorization = new BucketAuthorization() {
            @Override
            public Optional<BucketWriteScope> currentScope(int id) {
                return Optional.ofNullable(scopes.get(id));
            }

            @Override
            public boolean isCurrent(BucketWriteScope candidate) {
                return candidate != null && candidate.sameGrant(scopes.get(candidate.getBucketId()));
            }
        };

        private Fixture() {
            this(false);
        }

        private Fixture(boolean useBarrier) {
            barrier = useBarrier ? new SnapshotBarrierDataSource(schema.source) : null;
            javax.sql.DataSource source = useBarrier ? barrier : schema.source;
            buckets = new JdbcBucketStore(source);
            ownership = new JdbcBucketOwnershipRepository(source);
            control = new JdbcRebalanceStore(source);
            buckets.initialize(64, List.of("a", "b"));
            a = buckets.openSession("a", "http://a");
            b = buckets.openSession("b", "http://b");
            c = buckets.openSession("c", "http://c");
            for (BrokerSession member : List.of(a, b, c)) {
                control.setReady(member, true);
                schema.jdbc.update("UPDATE ast_buckets SET owner_instance_id=?,lease_expire_at_ms="
                                + FailoverTestSchema.NOW + "+30000 WHERE owner_broker_id=?",
                        member.getInstanceId(), member.getBrokerId());
            }
            for (BucketData bucket : buckets.buckets()) {
                if ("a".equals(bucket.getOwnerBrokerId())) {
                    scopes.put(bucket.getId(), new BucketWriteScope(bucket.getId(), "a", a.getInstanceId(), bucket.getEpoch()));
                }
            }
        }

        private BucketTransferData manual(int bucket) {
            return buckets.requestTransfer(bucket, "b", Instant.now(), scopes.get(bucket), a, authorization);
        }

        private void plan() {
            assertNotNull(control.acquireLease(a, Duration.ofSeconds(30)));
            assertTrue(control.refreshPlan(a, 1, Duration.ofSeconds(30)));
            schema.jdbc.update("UPDATE ast_rebalance_control SET stable_since_ms=" + FailoverTestSchema.NOW + "-30001");
            assertTrue(control.refreshPlan(a, 1, Duration.ofSeconds(30)));
        }

        private RebalanceIntent started() {
            plan();
            RebalanceIntent intent = control.intents().stream().filter(candidate -> "a".equals(candidate.getSourceBrokerId()))
                    .findFirst().orElseThrow();
            String transfer = java.util.UUID.randomUUID().toString();
            schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch,origin,intent_id) "
                            + "VALUES(?,?,? ,?,'DRAINING',?,?,'AUTO',?)", transfer, intent.getBucketId(), "a", "c", schema.now(), intent.getSourceEpoch(), intent.getId());
            schema.jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id=? WHERE id=?", transfer, intent.getBucketId());
            schema.jdbc.update("UPDATE ast_rebalance_intents SET status='DRAINING',attempt_count=1,transfer_id=? WHERE id=?", transfer, intent.getId());
            return intent;
        }

        private RebalanceIntent intent(String id) {
            return control.intents().stream().filter(intent -> id.equals(intent.getId())).findFirst().orElseThrow();
        }

        private RebalanceIntent ownReady() {
            return control.intents().stream().filter(intent -> "READY".equals(intent.getStatus())
                    && "a".equals(intent.getSourceBrokerId())).findFirst().orElseThrow();
        }

        private List<RebalanceIntent> reserve() {
            RebalanceLease lease = control.currentLease();
            BrokerSession coordinator = lease.getBrokerId().equals("a") ? a : b;
            return control.reserveReady(coordinator, lease.getCoordinationEpoch(), new RebalanceMigrationPolicy());
        }

        private void process(IntPredicate idle) {
            buckets.processRebalance(a, authorization, idle);
        }

        private int count(String sql) {
            return schema.jdbc.queryForObject(sql, Integer.class);
        }

        @Override
        public void close() {
            c.close();
            b.close();
            a.close();
            schema.close();
        }
    }
}
