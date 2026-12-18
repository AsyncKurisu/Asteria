package dev.asteria.broker.cluster;

import dev.asteria.storage.BrokerData;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.BucketOwnershipResult;
import dev.asteria.storage.ExpiredBucketBatch;
import dev.asteria.storage.BucketWriteScope;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class BrokerFailoverScannerTest {
    private static final Instant EXPIRED = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void rendezvousRankingDependsOnlyOnStableBrokerIdentity() {
        List<BrokerData> members = List.of(member("b", true), member("a", true), member("c", true));
        assertEquals(List.of("a", "c", "b"), BrokerFailoverScanner.rankedCandidates(0, members, "old")
                .stream().map(BrokerData::getId).toList());
        List<BrokerData> restarted = List.of(new BrokerData("c", "different", "ONLINE", EXPIRED,
                "new-instance", true), member("a", true), member("b", true));
        assertEquals(List.of("a", "c", "b"), BrokerFailoverScanner.rankedCandidates(0, restarted, "old")
                .stream().map(BrokerData::getId).toList());
    }

    @Test
    void databaseObservationControlsExpiryRankFallbackAndStableJitter() throws Exception {
        FakeOperations operations = new FakeOperations();
        operations.members = List.of(member("a", true), member("b", true), member("old", true));
        String self = BrokerFailoverScanner.rankedCandidates(0, operations.members, "old").get(1).getId();
        AtomicInteger samples = new AtomicInteger();
        AtomicLong monotonic = new AtomicLong(Long.MAX_VALUE / 2);
        try (BrokerFailoverScanner scanner = scanner(operations, self, monotonic, bound -> {
            samples.incrementAndGet();
            return Duration.ofMillis(250).toNanos();
        }, 8, 2)) {
            operations.databaseTime = EXPIRED.plusMillis(1100);
            scanner.scanOnce();
            assertEquals(0, operations.claims.get());
            operations.databaseTime = EXPIRED.plusMillis(1250);
            scanner.scanOnce();
            scanner.scanOnce();
            assertTrue(operations.claimed.await(5, TimeUnit.SECONDS));
            assertEquals(1, samples.get(), "jitter sampled once for the same expected ownership tuple");
            assertEquals(1, operations.claims.get(), "second-ranked healthy member falls back after DB-time stagger");
        }
    }

    @Test
    void nonexpiredAndUnreadyOrCurrentOwnerNeverBecomeCandidates() {
        FakeOperations operations = new FakeOperations();
        operations.members = List.of(member("old", true), member("self", false));
        try (BrokerFailoverScanner scanner = scanner(operations, "self", new AtomicLong(), bound -> 0, 8, 2)) {
            scanner.scanOnce();
            assertEquals(0, operations.claims.get());
            operations.members = List.of(member("self", true));
            operations.databaseTime = EXPIRED.minusMillis(1);
            scanner.scanOnce();
            assertEquals(0, operations.claims.get());
            operations.valid = false;
            scanner.scanOnce();
            assertEquals(2, operations.scans.get());
        }
        assertTrue(BrokerFailoverScanner.rankedCandidates(0, operations.members, "self").isEmpty());
    }

    @Test
    void fullWaveDrainsWithoutAnotherScanWhenTwoClaimsAreBusy() throws Exception {
        FakeOperations operations = new FakeOperations();
        operations.buckets = java.util.stream.IntStream.range(0, 8)
                .mapToObj(BrokerFailoverScannerTest::bucket).toList();
        operations.block = new CountDownLatch(1);
        operations.entered = new CountDownLatch(2);
        operations.accepted = new CountDownLatch(8);
        try (BrokerFailoverScanner scanner = scanner(operations, "self", new AtomicLong(), bound -> 0, 8, 2)) {
            scanner.scanOnce();
            assertTrue(operations.entered.await(5, TimeUnit.SECONDS));
            assertEquals(2, operations.claims.get());
            operations.block.countDown();
            assertTrue(operations.accepted.await(5, TimeUnit.SECONDS),
                    () -> "Only " + operations.claims.get() + " of 8 claims survived this wave");
            assertEquals(8, operations.claims.get());
            assertEquals(2, operations.maximum.get());
            assertEquals(1, operations.scans.get());
        }
    }

    @Test
    void queuedClaimsRecheckReadinessAfterSessionLoss() throws Exception {
        FakeOperations operations = new FakeOperations();
        operations.buckets = List.of(bucket(0), bucket(1), bucket(2));
        operations.block = new CountDownLatch(1);
        operations.entered = new CountDownLatch(1);
        CountDownLatch checks = new CountDownLatch(3);
        try (BrokerFailoverScanner scanner = scanner(operations, "self", new AtomicLong(), bound -> 0, 3, 1)) {
            scanner.scanOnce();
            assertTrue(operations.entered.await(5, TimeUnit.SECONDS));
            operations.valid = false;
            scanner.permitWhile(() -> {
                checks.countDown();
                return true;
            });
            operations.block.countDown();
            // One check before accepting the first result and one before each queued claim.
            assertTrue(checks.await(5, TimeUnit.SECONDS));
        }
        assertEquals(1, operations.claims.get());
        assertEquals(1, operations.accepted.getCount());
    }

    @Test
    void boundedClaimsDoNotBlockCursorProgressAndCloseInterruptsWorkers() throws Exception {
        FakeOperations operations = new FakeOperations();
        operations.buckets = List.of(bucket(0), bucket(1), bucket(2), bucket(3));
        operations.block = new CountDownLatch(1);
        operations.entered = new CountDownLatch(2);
        BrokerFailoverScanner scanner = scanner(operations, "self", new AtomicLong(), bound -> 0, 2, 2);
        try {
            scanner.scanOnce();
            assertTrue(operations.entered.await(5, TimeUnit.SECONDS));
            scanner.scanOnce();
            scanner.scanOnce();
            assertEquals(2, operations.claims.get());
            assertEquals(List.of(-1, 1, 3), operations.cursors);
            assertEquals(2, operations.maximum.get());
        } finally {
            scanner.close();
        }
        assertEquals(0, operations.active.get());
        scanner.scanOnce();
        assertEquals(3, operations.scans.get());
    }

    @Test
    void uncertainCommitOnlyReconcilesUntilReadSucceeds() throws Exception {
        FakeOperations operations = new FakeOperations();
        operations.failClaim = true;
        operations.failConfirm = true;
        AtomicLong monotonic = new AtomicLong();
        try (BrokerFailoverScanner scanner = scanner(operations, "self", monotonic, bound -> 0, 8, 1)) {
            scanner.scanOnce();
            assertTrue(operations.confirmed.await(5, TimeUnit.SECONDS));
            operations.failConfirm = false;
            operations.buckets = List.of();
            monotonic.set(Duration.ofSeconds(2).toNanos());
            operations.accepted = new CountDownLatch(1);
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                while (operations.accepted.getCount() > 0) {
                    monotonic.addAndGet(Duration.ofMillis(100).toNanos());
                    scanner.scanOnce();
                    java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(1).toNanos());
                }
            });
            assertEquals(1, operations.claims.get(), "unknown commit must not be followed by blind claim retry");
            assertEquals(2, operations.confirms.get());
        }
    }

    @Test
    void runtimeReadinessStopsDatabaseWorkAndSnapshotIsAttemptedOncePerWave() throws Exception {
        FakeOperations operations = new FakeOperations();
        operations.buckets = List.of(bucket(0), bucket(0));
        try (BrokerFailoverScanner scanner = scanner(operations, "self", new AtomicLong(), bound -> 0, 8, 2)) {
            scanner.permitWhile(() -> false);
            scanner.scanOnce();
            assertEquals(0, operations.scans.get());
            scanner.permitWhile(() -> true);
            scanner.scanOnce();
            assertTrue(operations.claimed.await(5, TimeUnit.SECONDS));
            assertEquals(1, operations.claims.get());
        }
    }

    @Test
    void blockedFailoverClaimCannotConsumeManagerRenewalThreads() throws Exception {
        FakeOperations operations = new FakeOperations();
        operations.block = new CountDownLatch(1);
        operations.entered = new CountDownLatch(1);
        CountDownLatch renewedWhileClaimBlocked = new CountDownLatch(1);
        BucketData own = new BucketData(9, "self", "ACTIVE", null, 1, "instance",
                EXPIRED.plusSeconds(30), EXPIRED);
        BucketLeaseManager.Operations grantOperations = new BucketLeaseManager.Operations() {
            public List<BucketData> assignedBuckets() {
                return List.of(own);
            }

            public boolean sessionValid() {
                return true;
            }

            public BucketOwnershipResult acquire(BucketData bucket) {
                return new BucketOwnershipResult(true, own, null, EXPIRED);
            }

            public BucketOwnershipResult renew(BucketWriteScope scope) {
                if (operations.active.get() == 1) {
                    renewedWhileClaimBlocked.countDown();
                }
                return acquire(own);
            }

            public BucketOwnershipResult activate(BucketWriteScope scope) {
                return renew(scope);
            }

            public void recover(BucketWriteScope scope) {
            }
        };
        try (BucketLeaseManager manager = new BucketLeaseManager(grantOperations, Duration.ofMillis(10), 1,
                System::nanoTime);
             BrokerFailoverScanner scanner = new BrokerFailoverScanner(operations, "self", "instance",
                     Duration.ofMillis(10), 1, 1, System::nanoTime, bound -> 0)) {
            manager.start(scope -> { });
            scanner.start();
            assertTrue(operations.entered.await(5, TimeUnit.SECONDS));
            assertTrue(renewedWhileClaimBlocked.await(5, TimeUnit.SECONDS));
            assertEquals(1, operations.active.get());
        }
    }

    private BrokerFailoverScanner scanner(FakeOperations operations, String self, AtomicLong monotonic,
                                          java.util.function.LongUnaryOperator jitter, int batch, int concurrency) {
        return new BrokerFailoverScanner(operations, self, "instance", Duration.ofSeconds(1), batch,
                concurrency, monotonic::get, jitter);
    }

    private static BrokerData member(String id, boolean ready) {
        return new BrokerData(id, "http://unused", "ONLINE", EXPIRED, "instance", ready);
    }

    private static BucketData bucket(int id) {
        return new BucketData(id, "old", "ACTIVE", null, 1, "old-instance", EXPIRED, EXPIRED);
    }

    private static final class FakeOperations implements BrokerFailoverScanner.Operations {
        private volatile boolean valid = true;
        private volatile boolean failClaim;
        private volatile boolean failConfirm;
        private volatile Instant databaseTime = EXPIRED.plusSeconds(10);
        private volatile List<BrokerData> members = List.of(member("self", true));
        private List<BucketData> buckets = List.of(bucket(0));
        private final List<Integer> cursors = new ArrayList<>();
        private final AtomicInteger scans = new AtomicInteger();
        private final AtomicInteger claims = new AtomicInteger();
        private final AtomicInteger confirms = new AtomicInteger();
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger maximum = new AtomicInteger();
        private final CountDownLatch claimed = new CountDownLatch(1);
        private final CountDownLatch confirmed = new CountDownLatch(1);
        private volatile CountDownLatch accepted = new CountDownLatch(1);
        private CountDownLatch entered = new CountDownLatch(0);
        private CountDownLatch block = new CountDownLatch(0);

        public boolean sessionValid() {
            return valid;
        }

        public List<BrokerData> healthyMembers() {
            return members;
        }

        public ExpiredBucketBatch expiredBuckets(int after, int limit) {
            scans.incrementAndGet();
            cursors.add(after);
            return new ExpiredBucketBatch(buckets.stream().filter(bucket -> bucket.getId() > after).limit(limit).toList(), databaseTime);
        }

        public BucketOwnershipResult claim(BucketData expected) {
            claims.incrementAndGet();
            claimed.countDown();
            int running = active.incrementAndGet();
            maximum.accumulateAndGet(running, Math::max);
            entered.countDown();
            try {
                if (failClaim) {
                    throw new IllegalStateException("commit acknowledgement lost");
                }
                block.await();
                return result(expected);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            } finally {
                active.decrementAndGet();
            }
        }

        public BucketOwnershipResult confirm(BucketData expected) {
            confirms.incrementAndGet();
            confirmed.countDown();
            if (failConfirm) {
                throw new IllegalStateException("confirmation unavailable");
            }
            return result(expected);
        }

        public void accept(BucketOwnershipResult result, long begin) {
            accepted.countDown();
        }

        private BucketOwnershipResult result(BucketData expected) {
            BucketData claimedBucket = new BucketData(expected.getId(), "self", "RECOVERING", null,
                    expected.getEpoch() + 1, "instance", databaseTime.plusSeconds(30), databaseTime);
            return new BucketOwnershipResult(true, claimedBucket, null, databaseTime);
        }
    }
}
