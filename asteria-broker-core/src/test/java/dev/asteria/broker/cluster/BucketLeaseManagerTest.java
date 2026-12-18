package dev.asteria.broker.cluster;

import dev.asteria.storage.BucketData;
import dev.asteria.storage.BucketOwnershipResult;
import dev.asteria.storage.BucketWriteScope;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class BucketLeaseManagerTest {
    @Test
    void startedSchedulerRenewsPendingGrantWithoutStarvingItsRecovery() throws Exception {
        StartupRenewalProbe operations = new StartupRenewalProbe();
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(3), 1,
                operations.clock::get);
        try {
            manager.startRecovery(operations::recoverBatch);
            // Four groups have the same 750ms refresh cadence as 32 assignments / batch 8.
            for (int wave = 0; wave < 4; wave++) {
                operations.advance(wave, wave * 750L);
                assertTrue(operations.acquired[wave].await(5, TimeUnit.SECONDS), "Initial grant not acquired");
            }
            operations.advance(4, 3000);
            assertTrue(operations.otherRecoveryStarted.await(5, TimeUnit.SECONDS));
            operations.advance(5, 3740);
            operations.awaitArrival(6);
            assertEquals(0, operations.targetRenewals.get(),
                    "The target visit before its 3750ms renewal deadline must not renew early");
            assertEquals(1, operations.targetActivated.getCount(),
                    "Another recovery must still be holding the global recovery slot");
            operations.advance(6, 4500);
            assertTrue(operations.renewed[2].await(5, TimeUnit.SECONDS));
            operations.advance(7, 5250);
            assertTrue(operations.renewed[3].await(5, TimeUnit.SECONDS));
            operations.releaseOtherRecovery.countDown();
            assertTrue(operations.otherRecoveryReturned.await(5, TimeUnit.SECONDS));
            operations.advance(8, 6000);
            assertTrue(operations.renewed[0].await(5, TimeUnit.SECONDS));
            operations.advance(9, 6740);
            assertTrue(operations.targetActivated.await(5, TimeUnit.SECONDS),
                    "An overdue renewal must not starve the target's actual recovery/activation");
            operations.advance(10, 7500);
            assertTrue(operations.recovered[2].await(5, TimeUnit.SECONDS));
            operations.advance(11, 8250);
            assertTrue(operations.recovered[3].await(5, TimeUnit.SECONDS));
            operations.advance(12, 9000);
            assertTrue(operations.recoveredAgain.await(5, TimeUnit.SECONDS));
            operations.advance(13, 9760);
            assertTrue(operations.targetRenewedAfterActivation.await(5, TimeUnit.SECONDS));
            assertFalse(operations.targetExpired.get(),
                    "The started scheduler let recovery displace a due renewal until the 9s grant expired: "
                            + operations.trace);
            assertTrue(manager.currentScope(1).isPresent(), "The recovered target must retain a usable grant");
        } finally {
            operations.releaseAll();
            manager.close();
        }
    }

    @Test
    void batchesRemainStaggeredAcrossRenewalIntervals() {
        AtomicLong clock = new AtomicLong();
        Instant databaseTime = Instant.parse("2026-01-01T00:00:00Z");
        List<BucketData> buckets = java.util.stream.IntStream.range(0, 64)
                .mapToObj(id -> new BucketData(id, "broker", "ACTIVE", null, 1, "instance",
                        databaseTime.plusSeconds(30), databaseTime))
                .toList();
        BucketLeaseManager.Operations operations = new BucketLeaseManager.Operations() {
            public List<BucketData> assignedBuckets() {
                return buckets;
            }
            public boolean sessionValid() {
                return true;
            }
            public BucketOwnershipResult acquire(BucketData bucket) {
                return new BucketOwnershipResult(true, bucket, null, databaseTime);
            }
            public BucketOwnershipResult renew(BucketWriteScope scope) {
                return new BucketOwnershipResult(true, buckets.get(scope.getBucketId()), null, databaseTime);
            }
            public BucketOwnershipResult activate(BucketWriteScope scope) {
                return renew(scope);
            }
            public void recover(BucketWriteScope scope) { }
        };
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(1), 8, clock::get);
        try {
            assertEquals(Duration.ofMillis(500).toNanos(), manager.refreshDelayNanos(16));
            assertEquals(Duration.ofMillis(125).toNanos(), manager.refreshDelayNanos(64));
            try (BucketLeaseManager defaults = new BucketLeaseManager(operations, Duration.ofSeconds(10), 8, clock::get)) {
                assertEquals(Duration.ofSeconds(1).toNanos(), defaults.refreshDelayNanos(64));
            }
            List<List<BucketData>> groups = new java.util.ArrayList<>();
            var seen = new java.util.HashSet<Integer>();
            for (int slot = 0; slot < 8; slot++) {
                clock.set(Duration.ofMillis(125L * slot).toNanos());
                List<BucketData> group = manager.selectDueBuckets(buckets, clock.get());
                assertEquals(8, group.size());
                group.forEach(bucket -> assertTrue(seen.add(bucket.getId())));
                groups.add(group);
                group.forEach(manager::processBucket);
            }
            assertEquals(64, seen.size());
            for (int cycle = 1; cycle <= 3; cycle++) {
                for (int slot = 0; slot < groups.size(); slot++) {
                    clock.set(Duration.ofSeconds(cycle).plusMillis(125L * slot).toNanos());
                    List<BucketData> due = manager.selectDueBuckets(buckets, clock.get());
                    assertEquals(groups.get(slot), due);
                    due.forEach(manager::processBucket);
                }
            }
        } finally {
            manager.close();
        }
    }

    @Test
    void incompleteRecoveryKeepsBucketHiddenUntilLaterBatchCompletes() throws Exception {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        BucketData recovering = new BucketData(0, "broker", "RECOVERING", null, 1, "instance",
                now.plusSeconds(30), now);
        var secondBatch = new java.util.concurrent.CountDownLatch(1);
        var finish = new java.util.concurrent.CountDownLatch(1);
        var activated = new java.util.concurrent.CountDownLatch(1);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        BucketLeaseManager.Operations operations = new BucketLeaseManager.Operations() {
            public List<BucketData> assignedBuckets() {
                return List.of(recovering);
            }
            public boolean sessionValid() {
                return true;
            }
            public BucketOwnershipResult acquire(BucketData bucket) {
                return result();
            }
            public BucketOwnershipResult renew(BucketWriteScope scope) {
                return result();
            }
            public BucketOwnershipResult activate(BucketWriteScope scope) {
                activated.countDown();
                return result();
            }
            public void recover(BucketWriteScope scope) { }
            private BucketOwnershipResult result() {
                return new BucketOwnershipResult(true, recovering, null, now);
            }
        };
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofMillis(100), 1, System::nanoTime);
        try {
            manager.startRecovery(scope -> {
                if (calls.incrementAndGet() == 1) {
                    return false;
                }
                secondBatch.countDown();
                try {
                    return finish.await(5, java.util.concurrent.TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            });
            assertTrue(secondBatch.await(5, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(manager.currentScope(0).isEmpty());
            assertEquals(1, activated.getCount());
            finish.countDown();
            assertTrue(activated.await(5, java.util.concurrent.TimeUnit.SECONDS));
        } finally {
            finish.countDown();
            manager.close();
        }
    }
    @Test
    void expiresLocalPermissionOnMonotonicBudgetAndRenewalCanRestoreIt() {
        AtomicLong nano = new AtomicLong();
        FakeOperations operations = new FakeOperations();
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10), 1, nano::get);
        manager.processBucket(operations.bucket);
        assertTrue(manager.currentScope(0).isPresent());
        assertEquals(1, manager.observedOwnedBuckets());
        nano.set(Duration.ofSeconds(30).toNanos());
        assertEquals(0, manager.observedOwnedBuckets());
        assertTrue(manager.currentScope(0).isEmpty());
        manager.processBucket(operations.bucket);
        assertTrue(manager.currentScope(0).isPresent());
        manager.close();
        assertTrue(manager.currentScope(0).isEmpty());
    }

    @Test
    void explicitRejectionFencesCycleAndNeverAutomaticallyReacquiresIt() {
        FakeOperations operations = new FakeOperations();
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10), 1, () -> 0L);
        manager.processBucket(operations.bucket);
        operations.reject = true;
        manager.processBucket(operations.bucket);
        assertTrue(manager.currentScope(0).isEmpty());
        operations.reject = false;
        manager.processBucket(operations.bucket);
        assertEquals(1, operations.acquisitions);
        assertTrue(manager.currentScope(0).isEmpty());
        manager.close();
    }

    @Test
    void databaseFailureImmediatelyRemovesPermissionUntilRenewalConfirmsSameGrant() {
        FakeOperations operations = new FakeOperations();
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10), 1, () -> 0L);
        manager.processBucket(operations.bucket);
        operations.fail = true;
        manager.processBucket(operations.bucket);
        assertTrue(manager.currentScope(0).isEmpty());
        operations.fail = false;
        manager.processBucket(operations.bucket);
        assertTrue(manager.currentScope(0).isPresent());
        manager.close();
    }

    @Test
    void lostRenewalAcknowledgementRequiresDatabaseConfirmationOfSameEpoch() {
        FakeOperations operations = new FakeOperations();
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10), 1, () -> 0L);
        manager.processBucket(operations.bucket);
        BucketWriteScope original = manager.currentScope(0).orElseThrow();
        operations.fail = true;
        manager.processBucket(operations.bucket);
        assertFalse(manager.isCurrent(original));
        operations.fail = false;
        manager.processBucket(operations.bucket);
        assertTrue(original.sameGrant(manager.currentScope(0).orElseThrow()));
        assertEquals(1, operations.acquisitions);
        manager.close();
    }

    @Test
    void onlyOneRenewalPerBucketIsInFlightAndCloseInterruptsIt() throws Exception {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        BucketData bucket = new BucketData(0, "broker", "ACTIVE", null, 1, "instance", now.plusSeconds(30), now);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var refreshes = new java.util.concurrent.CountDownLatch(3);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        BucketLeaseManager.Operations operations = new BucketLeaseManager.Operations() {
            public List<BucketData> assignedBuckets() {
                refreshes.countDown();
                return List.of(bucket);
            }
            public boolean sessionValid() {
                return true;
            }
            public BucketOwnershipResult acquire(BucketData ignored) {
                return result();
            }
            public BucketOwnershipResult renew(BucketWriteScope scope) {
                if (calls.incrementAndGet() > 1) {
                    entered.countDown();
                    try {
                        new java.util.concurrent.CountDownLatch(1).await();
                    } catch (InterruptedException expected) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("interrupted", expected);
                    }
                }
                return result();
            }
            public BucketOwnershipResult activate(BucketWriteScope scope) {
                return result();
            }
            public void recover(BucketWriteScope scope) { }
            private BucketOwnershipResult result() {
                return new BucketOwnershipResult(true, bucket, null, now);
            }
        };
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofMillis(1), 1, System::nanoTime);
        manager.start(scope -> { });
        assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
        assertTrue(refreshes.await(5, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(2, calls.get(), "repeated refresh must not start another renewal");
        long begin = System.nanoTime();
        manager.close();
        assertTrue(System.nanoTime() - begin < Duration.ofSeconds(4).toNanos());
        assertTrue(manager.currentScope(0).isEmpty());
    }

    @Test
    void recoveringGrantIsAvailableOnlyToRecoveryThreadBeforeAdmission() {
        FakeOperations operations = new FakeOperations();
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10), 1, () -> 0L);
        operations.onRecover = scope -> {
            assertTrue(manager.currentScope(0).isEmpty());
            assertTrue(manager.isCurrent(scope));
            AtomicLong visible = new AtomicLong(-1);
            Thread observer = new Thread(() -> visible.set(manager.isCurrent(scope) ? 1 : 0));
            observer.start();
            try {
                observer.join();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                fail(interrupted);
            }
            assertEquals(0, visible.get());
        };
        manager.processBucket(operations.bucket);
        assertTrue(manager.currentScope(0).isPresent());
        manager.close();
    }

    @Test
    void lostSessionPermanentlyRevokesAllLocalGrants() {
        FakeOperations operations = new FakeOperations();
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10), 1, () -> 0L);
        manager.processBucket(operations.bucket);
        operations.valid = false;
        assertTrue(manager.currentScope(0).isEmpty());
        operations.valid = true;
        manager.processBucket(operations.bucket);
        assertTrue(manager.currentScope(0).isEmpty());
        assertEquals(1, operations.acquisitions);
        manager.close();
    }

    @Test
    void explicitHandoffBackToSameSessionReplacesItsPreviousGrant() {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        BucketData first = new BucketData(0, "broker", "ACTIVE", null, 1, "instance", now.plusSeconds(30), now);
        BucketData returned = new BucketData(0, "broker", "ACTIVE", null, 3, "instance", now.plusSeconds(30), now);
        BucketLeaseManager.Operations operations = new BucketLeaseManager.Operations() {
            public List<BucketData> assignedBuckets() {
                return List.of(first);
            }
            public boolean sessionValid() {
                return true;
            }
            public BucketOwnershipResult acquire(BucketData bucket) {
                return new BucketOwnershipResult(true, bucket, null, now);
            }
            public BucketOwnershipResult renew(BucketWriteScope scope) {
                return new BucketOwnershipResult(true, scope.getEpoch() == 1 ? first : returned, null, now);
            }
            public BucketOwnershipResult activate(BucketWriteScope scope) {
                return renew(scope);
            }
            public void recover(BucketWriteScope scope) { }
            public boolean isExplicitHandoff(BucketData bucket, BucketWriteScope old) {
                return bucket.getEpoch() > old.getEpoch();
            }
        };
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10), 1, () -> 0L);
        manager.processBucket(first);
        BucketWriteScope old = manager.currentScope(0).orElseThrow();
        manager.processBucket(returned);
        assertFalse(manager.isCurrent(old));
        assertEquals(3, manager.currentScope(0).orElseThrow().getEpoch());
        manager.processBucket(first);
        assertEquals(3, manager.currentScope(0).orElseThrow().getEpoch());
        manager.close();
    }

    @Test
    void blockedRecoveryDoesNotPreventAnotherBucketFromRenewing() throws Exception {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        List<BucketData> buckets = List.of(
                new BucketData(0, "broker", "ACTIVE", null, 1, "instance", now.plusSeconds(30), now),
                new BucketData(1, "broker", "ACTIVE", null, 1, "instance", now.plusSeconds(30), now));
        var recoveryStarted = new java.util.concurrent.CountDownLatch(1);
        var releaseRecovery = new java.util.concurrent.CountDownLatch(1);
        var otherRenewed = new java.util.concurrent.CountDownLatch(1);
        BucketLeaseManager.Operations operations = new BucketLeaseManager.Operations() {
            public List<BucketData> assignedBuckets() {
                return buckets;
            }
            public boolean sessionValid() {
                return true;
            }
            public BucketOwnershipResult acquire(BucketData bucket) {
                return new BucketOwnershipResult(true, bucket, null, now);
            }
            public BucketOwnershipResult renew(BucketWriteScope scope) {
                if (scope.getBucketId() == 1 && recoveryStarted.getCount() == 0) {
                    otherRenewed.countDown();
                }
                return new BucketOwnershipResult(true, buckets.get(scope.getBucketId()), null, now);
            }
            public BucketOwnershipResult activate(BucketWriteScope scope) {
                return renew(scope);
            }
            public void recover(BucketWriteScope scope) { }
        };
        BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofMillis(1), 2, System::nanoTime);
        try {
            manager.start(scope -> {
                recoveryStarted.countDown();
                try {
                    assertTrue(releaseRecovery.await(10, java.util.concurrent.TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            });
            assertTrue(recoveryStarted.await(5, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(otherRenewed.await(5, java.util.concurrent.TimeUnit.SECONDS));
        } finally {
            releaseRecovery.countDown();
            manager.close();
        }
    }

    private static final class StartupRenewalProbe implements BucketLeaseManager.Operations {
        private final Instant origin = Instant.parse("2026-01-01T00:00:00Z");
        private final AtomicLong clock = new AtomicLong();
        private final java.util.concurrent.ConcurrentMap<Integer, BucketData> rows = new java.util.concurrent.ConcurrentHashMap<>();
        private final java.util.List<String> trace = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final CountDownLatch[] arrivals = latches(14);
        private final CountDownLatch[] releases = latches(14);
        private final CountDownLatch[] acquired = latches(4);
        private final CountDownLatch[] renewed = latches(4);
        private final CountDownLatch[] recovered = latches(4);
        private final CountDownLatch otherRecoveryStarted = new CountDownLatch(1);
        private final CountDownLatch releaseOtherRecovery = new CountDownLatch(1);
        private final CountDownLatch otherRecoveryReturned = new CountDownLatch(1);
        private final CountDownLatch recoveredAgain = new CountDownLatch(1);
        private final CountDownLatch targetActivated = new CountDownLatch(1);
        private final CountDownLatch targetRenewedAfterActivation = new CountDownLatch(1);
        private final CountDownLatch stop = new CountDownLatch(1);
        private final AtomicInteger nextWave = new AtomicInteger();
        private final AtomicInteger releasedWave = new AtomicInteger(-1);
        private final AtomicInteger targetRenewals = new AtomicInteger();
        private final AtomicBoolean heldOtherRecovery = new AtomicBoolean();
        private final AtomicBoolean targetExpired = new AtomicBoolean();
        private final AtomicBoolean stopping = new AtomicBoolean();

        private StartupRenewalProbe() {
            for (int id = 0; id < 4; id++) {
                rows.put(id, bucket(id, "RECOVERING", origin.plusSeconds(9)));
            }
        }

        private static CountDownLatch[] latches(int count) {
            return java.util.stream.IntStream.range(0, count)
                    .mapToObj(ignored -> new CountDownLatch(1)).toArray(CountDownLatch[]::new);
        }

        private void awaitArrival(int wave) throws Exception {
            assertTrue(arrivals[wave].await(5, TimeUnit.SECONDS), "Scheduler did not reach wave " + wave);
        }

        private void advance(int wave, long millis) throws Exception {
            awaitArrival(wave);
            clock.set(Duration.ofMillis(millis).toNanos());
            releasedWave.set(wave);
            releases[wave].countDown();
        }

        @Override
        public List<BucketData> assignedBuckets() {
            int wave = nextWave.getAndIncrement();
            try {
                if (wave >= arrivals.length) {
                    stop.await(5, TimeUnit.SECONDS);
                    return List.of();
                }
                arrivals[wave].countDown();
                if (!releases[wave].await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Test did not release scheduler wave " + wave);
                }
                return stopping.get() ? List.of() : java.util.stream.IntStream.range(0, 4).mapToObj(rows::get).toList();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return List.of();
            }
        }

        @Override
        public boolean sessionValid() {
            return !stopping.get();
        }

        @Override
        public BucketOwnershipResult acquire(BucketData expected) {
            BucketData granted = bucket(expected.getId(), "RECOVERING", now().plusSeconds(9));
            rows.put(expected.getId(), granted);
            event(expected.getId(), "acquire");
            acquired[expected.getId()].countDown();
            return result(granted, true);
        }

        @Override
        public BucketOwnershipResult renew(BucketWriteScope scope) {
            int id = scope.getBucketId();
            BucketData current = rows.get(id);
            boolean applied = current.getLeaseExpireAt().isAfter(now());
            if (id == 1) {
                targetRenewals.incrementAndGet();
                if (!applied) {
                    targetExpired.set(true);
                }
            }
            BucketData updated = applied ? bucket(id, current.getState(), now().plusSeconds(9)) : current;
            rows.put(id, updated);
            event(id, applied ? "renew" : "renew-expired");
            renewed[id].countDown();
            if (id == 1 && targetActivated.getCount() == 0) {
                targetRenewedAfterActivation.countDown();
            }
            return result(updated, applied);
        }

        @Override
        public BucketOwnershipResult activate(BucketWriteScope scope) {
            int id = scope.getBucketId();
            BucketData current = rows.get(id);
            boolean applied = current.getLeaseExpireAt().isAfter(now());
            // Match repository.activate: activation retains the existing physical DB expiry.
            BucketData updated = applied ? bucket(id, "ACTIVE", current.getLeaseExpireAt()) : current;
            rows.put(id, updated);
            event(id, applied ? "activate-preserving-expiry" : "activate-expired");
            if (id == 1 && applied) {
                targetActivated.countDown();
            }
            return result(updated, applied);
        }

        @Override
        public void recover(BucketWriteScope scope) {
            throw new AssertionError("Started recovery must use the supplied batch callback");
        }

        private boolean recoverBatch(BucketWriteScope scope) {
            int id = scope.getBucketId();
            event(id, "recover");
            recovered[id].countDown();
            if (id == 0 && heldOtherRecovery.compareAndSet(false, true)) {
                otherRecoveryStarted.countDown();
                try {
                    assertTrue(releaseOtherRecovery.await(5, TimeUnit.SECONDS), "Other recovery was not released");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    otherRecoveryReturned.countDown();
                }
                return false;
            }
            if (id == 0) {
                recoveredAgain.countDown();
            }
            return id == 1;
        }

        private BucketData bucket(int id, String state, Instant expiry) {
            return new BucketData(id, "broker", state, null, 1, "instance", expiry, now());
        }

        private Instant now() {
            return origin.plusNanos(clock.get());
        }

        private BucketOwnershipResult result(BucketData data, boolean applied) {
            return new BucketOwnershipResult(applied, data, applied ? null : "OWNERSHIP_EXPIRED_OR_CHANGED", now());
        }

        private void event(int id, String action) {
            String entry = "wave=" + releasedWave.get() + " timeMillis=" + Duration.ofNanos(clock.get()).toMillis()
                    + " bucket=" + id + " action=" + action
                    + " expiryMillis=" + Duration.between(origin, rows.get(id).getLeaseExpireAt()).toMillis();
            trace.add(entry);
            System.out.println("STARTUP_RENEWAL_PROBE " + entry);
        }

        private void releaseAll() {
            stopping.set(true);
            releaseOtherRecovery.countDown();
            for (CountDownLatch release : releases) {
                release.countDown();
            }
            stop.countDown();
        }
    }

    private static final class FakeOperations implements BucketLeaseManager.Operations {
        private final Instant now = Instant.parse("2026-01-01T00:00:00Z");
        private final BucketData bucket = new BucketData(0, "broker", "ACTIVE", null, 1,
                "instance", now.plusSeconds(30), now);
        private boolean reject;
        private boolean fail;
        private boolean valid = true;
        private int acquisitions;
        private java.util.function.Consumer<BucketWriteScope> onRecover = scope -> { };

        public List<BucketData> assignedBuckets() {

            return List.of(bucket);

        }
        public boolean sessionValid() {
            return valid;
        }
        public BucketOwnershipResult acquire(BucketData expected) {
            acquisitions++;
            return result(true);
        }
        public BucketOwnershipResult renew(BucketWriteScope scope) {
            if (fail) {
                throw new IllegalStateException("database unavailable");
            }
            return result(!reject);
        }
        public BucketOwnershipResult activate(BucketWriteScope scope) {
            return result(true);
        }
        public void recover(BucketWriteScope scope) {
            onRecover.accept(scope);
        }
        private BucketOwnershipResult result(boolean applied) {
            return new BucketOwnershipResult(applied, bucket, applied ? null : "OWNERSHIP_EXPIRED_OR_CHANGED", now);
        }
    }
}
