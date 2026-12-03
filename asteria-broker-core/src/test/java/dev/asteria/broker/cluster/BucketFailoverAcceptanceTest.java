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
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class BucketFailoverAcceptanceTest {
    private final Instant databaseTime = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void committedGrantIsHiddenUntilRecoveryAndUsesRequestStartBudget() throws Exception {
        AtomicLong clock = new AtomicLong();
        TestOperations operations = new TestOperations();
        CountDownLatch recoveryEntered = new CountDownLatch(1);
        CountDownLatch finishRecovery = new CountDownLatch(1);
        try (BucketLeaseManager manager = manager(operations, clock)) {
            manager.startRecovery(scope -> {
                recoveryEntered.countDown();
                try {
                    return finishRecovery.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            });
            clock.set(Duration.ofSeconds(31).toNanos());
            assertFalse(accept(manager, result(operations.bucket), 0));
            clock.set(Duration.ofSeconds(2).toNanos());
            assertTrue(accept(manager, result(operations.bucket), 0));
            operations.assigned = List.of(operations.bucket);
            assertTrue(recoveryEntered.await(5, TimeUnit.SECONDS));
            assertTrue(manager.currentScope(0).isEmpty());
            clock.set(Duration.ofSeconds(30).toNanos());
            assertFalse(manager.isCurrent(scope(2)));
            finishRecovery.countDown();
        } finally {
            finishRecovery.countDown();
        }
    }

    @Test
    void invalidAndStaleConfirmationNeverReplaceNewerGrant() throws Exception {
        AtomicLong clock = new AtomicLong();
        TestOperations operations = new TestOperations();
        try (BucketLeaseManager manager = manager(operations, clock)) {
            assertFalse(accept(manager, new BucketOwnershipResult(false, operations.bucket, "CONFLICT", databaseTime), 0));
            assertFalse(accept(manager, result(bucket(2, "other", "RECOVERING")), 0));
            assertFalse(accept(manager, result(bucket(2, "instance", "ACTIVE")), 0));
            assertFalse(accept(manager, new BucketOwnershipResult(true, operations.bucket, null), 0));
            assertTrue(accept(manager, result(bucket(4, "instance", "RECOVERING")), 0));
            assertFalse(accept(manager, result(operations.bucket), 0));
            assertFalse(accept(manager, result(bucket(4, "instance", "RECOVERING")), 0));
            manager.close();
            assertFalse(accept(manager, result(bucket(5, "instance", "RECOVERING")), 0));
        }
    }

    @Test
    void explicitHigherFailoverCanReplaceFencedEpochButSessionLossCannot() throws Exception {
        TestOperations operations = new TestOperations();
        AtomicLong clock = new AtomicLong();
        try (BucketLeaseManager manager = manager(operations, clock)) {
            operations.bucket = bucket(1, "instance", "ACTIVE");
            manager.processBucket(operations.bucket);
            operations.reject = true;
            manager.processBucket(operations.bucket);
            assertTrue(manager.currentScope(0).isEmpty());
            assertFalse(accept(manager, result(bucket(1, "instance", "RECOVERING")), 0));
            assertTrue(accept(manager, result(bucket(3, "instance", "RECOVERING")), 0));
            operations.valid = false;
            assertFalse(manager.isCurrent(scope(3)));
            operations.valid = true;
            assertFalse(accept(manager, result(bucket(4, "instance", "RECOVERING")), 0));
        }
    }

    @Test
    void staleRenewalCannotEraseOrReplaceAcceptedHigherEpoch() throws Exception {
        for (boolean rejected : List.of(false, true)) {
            AtomicLong clock = new AtomicLong();
            CountDownLatch renewalEntered = new CountDownLatch(1);
            CountDownLatch releaseRenewal = new CountDownLatch(1);
            TestOperations operations = new TestOperations() {
                @Override
                public BucketOwnershipResult renew(BucketWriteScope scope) {
                    if (scope.getEpoch() == 1) {
                        renewalEntered.countDown();
                        try {
                            assertTrue(releaseRenewal.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                        return new BucketOwnershipResult(!rejected, bucket(1, "instance", "ACTIVE"), null, databaseTime);
                    }
                    return super.renew(scope);
                }
            };
            operations.bucket = bucket(1, "instance", "RECOVERING");
            try (BucketLeaseManager manager = manager(operations, clock)) {
                manager.processBucket(operations.bucket);
                Thread oldRenewal = new Thread(() -> manager.processBucket(operations.bucket));
                oldRenewal.start();
                assertTrue(renewalEntered.await(5, TimeUnit.SECONDS));
                assertTrue(accept(manager, result(bucket(3, "instance", "RECOVERING")), 0));
                releaseRenewal.countDown();
                oldRenewal.join(5000);
                assertFalse(oldRenewal.isAlive());
                assertFalse(accept(manager, result(bucket(3, "instance", "RECOVERING")), 0),
                        "higher grant must survive an old response");
            } finally {
                releaseRenewal.countDown();
            }
        }
    }

    private boolean accept(BucketLeaseManager manager, BucketOwnershipResult result, long begin) throws Exception {
        return (boolean) BucketLeaseManager.class.getMethod("acceptFailover", BucketOwnershipResult.class, long.class)
                .invoke(manager, result, begin);
    }

    private BucketLeaseManager manager(TestOperations operations, AtomicLong clock) {
        return new BucketLeaseManager(operations, Duration.ofMillis(10), 1, clock::get);
    }

    private BucketOwnershipResult result(BucketData bucket) {
        return new BucketOwnershipResult(true, bucket, null, databaseTime);
    }

    private BucketData bucket(long epoch, String instance, String state) {
        return new BucketData(0, "broker", state, null, epoch, instance,
                databaseTime.plusSeconds(30), databaseTime);
    }

    private BucketWriteScope scope(long epoch) {
        return new BucketWriteScope(0, "broker", "instance", epoch);
    }

    private class TestOperations implements BucketLeaseManager.Operations {
        private BucketData bucket = bucket(2, "instance", "RECOVERING");
        private volatile List<BucketData> assigned = List.of();
        private boolean valid = true;
        private boolean reject;

        public List<BucketData> assignedBuckets() {
            return assigned;
        }

        public boolean sessionValid() {
            return valid;
        }

        public BucketOwnershipResult acquire(BucketData expected) {
            return result(bucket);
        }

        public BucketOwnershipResult renew(BucketWriteScope scope) {
            return new BucketOwnershipResult(!reject, bucket, null, databaseTime);
        }

        public BucketOwnershipResult activate(BucketWriteScope scope) {
            return result(bucket);
        }

        public void recover(BucketWriteScope scope) {
        }

        public boolean isSessionGrant(BucketData candidate) {
            return "broker".equals(candidate.getOwnerBrokerId()) && "instance".equals(candidate.getOwnerInstanceId());
        }
    }
}
