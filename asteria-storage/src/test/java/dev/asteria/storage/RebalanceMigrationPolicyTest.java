package dev.asteria.storage;

import java.time.Duration;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RebalanceMigrationPolicyTest {
    @Test
    void approvedDefaultsAndInjectedJitterAreBounded() {
        RebalanceMigrationPolicy defaults = new RebalanceMigrationPolicy();
        assertEquals(4, defaults.getMaxConcurrentMigrations());
        assertEquals(2, defaults.getBatchSize());
        assertEquals(2000, defaults.getMigrationIntervalMillis());
        assertEquals(300000, defaults.getDrainTimeoutMillis());
        assertEquals(3, defaults.getMaxMigrationAttempts());
        assertEquals(5000, defaults.getRetryDelayMillis());
        RebalanceMigrationPolicy maximum = policy(4, 2, Duration.ofSeconds(5), bound -> bound);
        assertEquals(7250, maximum.nextRetryAt(1000));
        assertThrows(IllegalArgumentException.class, () -> policy(4, 2, Duration.ofSeconds(5), bound -> bound + 1).nextRetryAt(0));
        assertThrows(IllegalArgumentException.class, () -> policy(4, 2, Duration.ofSeconds(5), bound -> -1).nextRetryAt(0));
        assertThrows(ArithmeticException.class, () -> maximum.nextRetryAt(Long.MAX_VALUE));
    }

    @Test
    void invalidLimitsAndUnrepresentableDurationsFailBeforeAdmission() {
        assertThrows(IllegalArgumentException.class, () -> policy(0, 1, Duration.ofSeconds(1), bound -> 0));
        assertThrows(IllegalArgumentException.class, () -> policy(2, 3, Duration.ofSeconds(1), bound -> 0));
        assertThrows(IllegalArgumentException.class, () -> policy(4, 2, Duration.ZERO, bound -> 0));
        assertThrows(IllegalArgumentException.class, () -> policy(4, 2, Duration.ofNanos(1), bound -> 0));
        assertThrows(IllegalArgumentException.class, () -> policy(4, 2, Duration.ofSeconds(Long.MAX_VALUE), bound -> 0));
        assertThrows(IllegalArgumentException.class, () -> policy(4, 2, Duration.ofMillis(Long.MAX_VALUE), bound -> 0));
        assertThrows(IllegalArgumentException.class, () -> new RebalanceMigrationPolicy().validateBucketCount(3));
    }

    private RebalanceMigrationPolicy policy(int concurrent, int batch, Duration delay, java.util.function.LongUnaryOperator jitter) {
        return new RebalanceMigrationPolicy(concurrent, batch, Duration.ofSeconds(2), Duration.ofMinutes(5), 3, delay, jitter);
    }
}
