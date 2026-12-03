package dev.asteria.server;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class BrokerPropertiesTest {
    @Test
    void rebalanceDefaultsAreIndependentOfFailover() throws Exception {
        var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(
                java.util.Map.of("asteria.broker.id", "broker", "asteria.broker.failover-enabled", "false"));
        var binder = new org.springframework.boot.context.properties.bind.Binder(source);
        var target = org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT);
        BrokerProperties defaults = binder.bind("asteria.broker", target).get();
        assertEquals(true, defaults.isRebalanceEnabled());
        assertEquals(Duration.ofSeconds(5), defaults.getRebalanceCheckInterval());
        assertEquals(Duration.ofSeconds(30), defaults.getRebalanceLeaseDuration());
        assertEquals(Duration.ofSeconds(10), defaults.getRebalanceRenewInterval());
        assertEquals(Duration.ofSeconds(30), defaults.getRebalanceMembershipStableDuration());
        assertEquals(4, defaults.getRebalanceMaxConcurrentMigrations());
        assertEquals(2, defaults.getRebalanceBatchSize());
        assertEquals(Duration.ofSeconds(2), defaults.getRebalanceMigrationInterval());
        assertEquals(Duration.ofMinutes(5), defaults.getRebalanceDrainTimeout());
        assertEquals(3, defaults.getRebalanceMaxMigrationAttempts());
        assertEquals(Duration.ofSeconds(5), defaults.getRebalanceRetryDelay());
    }

    @Test
    void rebalanceBindingRejectsUnsafeLimitsAndDurations() {
        var values = new java.util.HashMap<String, Object>();
        values.put("asteria.broker.id", "broker");
        var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(values);
        var binder = new org.springframework.boot.context.properties.bind.Binder(source);
        var target = org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT);
        for (String property : new String[]{"check-interval", "lease-duration", "renew-interval",
                "membership-stable-duration", "migration-interval", "drain-timeout", "retry-delay"}) {
            source.put("asteria.broker.rebalance-" + property, "0ms");
            assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target), property);
            values.remove("asteria.broker.rebalance-" + property);
        }
        source.put("asteria.broker.rebalance-lease-duration", "29s");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        values.remove("asteria.broker.rebalance-lease-duration");
        source.put("asteria.broker.rebalance-batch-size", "5");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        values.remove("asteria.broker.rebalance-batch-size");
        source.put("asteria.broker.rebalance-max-concurrent-migrations", "65");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
    }

    @Test
    void rebalancePropertiesSupportExplicitOverridesAndRejectOverflow() {
        var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(
                java.util.Map.of("asteria.broker.id", "broker", "asteria.broker.rebalance-enabled", "false",
                        "asteria.broker.rebalance-check-interval", "17ms", "asteria.broker.rebalance-lease-duration", "6s",
                        "asteria.broker.rebalance-renew-interval", "2s", "asteria.broker.rebalance-max-concurrent-migrations", "3",
                        "asteria.broker.rebalance-batch-size", "1"));
        var binder = new org.springframework.boot.context.properties.bind.Binder(source);
        var target = org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT);
        var configured = binder.bind("asteria.broker", target).get();
        assertFalse(configured.isRebalanceEnabled());
        assertEquals(Duration.ofMillis(17), configured.getRebalanceCheckInterval());
        assertEquals(Duration.ofSeconds(6), configured.getRebalanceLeaseDuration());
        assertEquals(3, configured.getRebalanceMaxConcurrentMigrations());
        assertEquals(1, configured.getRebalanceBatchSize());
        source.put("asteria.broker.rebalance-check-interval", "999999999999999999999d");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        source.put("asteria.broker.rebalance-check-interval", "1ns");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
    }

    @Test
    void failoverDefaultsAndLimitsAreBoundThroughSpring() throws Exception {
        var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(
                java.util.Map.of("asteria.broker.id", "broker"));
        var binder = new org.springframework.boot.context.properties.bind.Binder(source);
        var target = org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT);
        BrokerProperties defaults = binder.bind("asteria.broker", target).get();
        assertEquals(true, defaults.isFailoverEnabled());
        assertEquals(Duration.ofSeconds(1), defaults.getFailoverScanInterval());
        assertEquals(8, defaults.getFailoverBatchSize());
        assertEquals(2, defaults.getFailoverMaxConcurrentClaims());
        source.put("asteria.broker.failover-enabled", "false");
        source.put("asteria.broker.failover-scan-interval", "100ms");
        source.put("asteria.broker.failover-batch-size", "3");
        source.put("asteria.broker.failover-max-concurrent-claims", "1");
        BrokerProperties configured = binder.bind("asteria.broker", target).get();
        assertEquals(false, BrokerProperties.class.getMethod("isFailoverEnabled").invoke(configured));
        assertEquals(Duration.ofMillis(100), BrokerProperties.class.getMethod("getFailoverScanInterval").invoke(configured));
        assertEquals(3, BrokerProperties.class.getMethod("getFailoverBatchSize").invoke(configured));
        assertEquals(1, BrokerProperties.class.getMethod("getFailoverMaxConcurrentClaims").invoke(configured));
        for (String invalid : new String[]{"0ms", "99ms", "-1s", "999999999999999999999d"}) {
            source.put("asteria.broker.failover-scan-interval", invalid);
            assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        }
        source.put("asteria.broker.failover-scan-interval", "1s");
        for (String invalid : new String[]{"0", "-1", "65"}) {
            source.put("asteria.broker.failover-batch-size", invalid);
            assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        }
        source.put("asteria.broker.failover-batch-size", "8");
        for (String invalid : new String[]{"0", "-1", "65"}) {
            source.put("asteria.broker.failover-max-concurrent-claims", invalid);
            assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        }
    }

    @Test
    void bucketLeaseConfigurationHasSafeDefaultsAndRejectsUnsafeValues() {
        var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(
                java.util.Map.of("asteria.broker.id", "broker"));
        var binder = new org.springframework.boot.context.properties.bind.Binder(source);
        var target = org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT);
        BrokerProperties defaults = binder.bind("asteria.broker", target).get();
        assertEquals(Duration.ofSeconds(30), defaults.getBucketLeaseDuration());
        assertEquals(Duration.ofSeconds(10), defaults.getBucketRenewInterval());
        assertEquals(8, defaults.getBucketRenewBatchSize());
        source.put("asteria.broker.bucket-lease-duration", "6s");
        source.put("asteria.broker.bucket-renew-interval", "2s");
        source.put("asteria.broker.bucket-renew-batch-size", "3");
        BrokerProperties configured = binder.bind("asteria.broker", target).get();
        assertEquals(Duration.ofSeconds(6), configured.getBucketLeaseDuration());
        assertEquals(Duration.ofSeconds(2), configured.getBucketRenewInterval());
        assertEquals(3, configured.getBucketRenewBatchSize());
        source.put("asteria.broker.bucket-lease-duration", "5s");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        source.put("asteria.broker.bucket-lease-duration", "6s");
        source.put("asteria.broker.bucket-renew-interval", "999ms");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
        source.put("asteria.broker.bucket-renew-interval", "2s");
        source.put("asteria.broker.bucket-renew-batch-size", "65");
        assertThrows(RuntimeException.class, () -> binder.bind("asteria.broker", target));
    }
    @Test
    void bindsRecoveryPropertiesAndDefaultsThroughSpring() {
        var values = new java.util.HashMap<String, Object>();
        values.put("asteria.broker.id", "broker");
        var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(values);
        var binder = new org.springframework.boot.context.properties.bind.Binder(source);
        BrokerProperties defaults = binder.bind("asteria.broker", org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT)).get();
        assertEquals(Duration.ofMillis(500), defaults.getRecoveryScanInterval());
        assertEquals(100, defaults.getRecoveryBatchSize());
        source.put("asteria.broker.recovery-scan-interval", "23ms");
        source.put("asteria.broker.recovery-batch-size", "7");
        BrokerProperties configured = binder.bind("asteria.broker", org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT)).get();
        assertEquals(Duration.ofMillis(23), configured.getRecoveryScanInterval());
        assertEquals(7, configured.getRecoveryBatchSize());
    }

    @Test
    void recoveryDefaultsAndValidation() {
        BrokerProperties defaults = new BrokerProperties("broker", "localhost", 0, Duration.ofSeconds(1));
        assertEquals(Duration.ofMillis(500), defaults.getRecoveryScanInterval());
        assertEquals(100, defaults.getRecoveryBatchSize());
        for (Duration invalid : new Duration[]{null, Duration.ZERO, Duration.ofNanos(1),
                Duration.ofMillis(-1), Duration.ofSeconds(Long.MAX_VALUE)}) {
            assertThrows(IllegalArgumentException.class, () -> recovery(invalid, 100));
        }
        assertThrows(IllegalArgumentException.class, () -> recovery(Duration.ofMillis(1), 0));
        assertThrows(IllegalArgumentException.class, () -> recovery(Duration.ofMillis(1), -1));
        assertEquals(7, recovery(Duration.ofMillis(1), 7).getRecoveryBatchSize());
    }

    private BrokerProperties recovery(Duration interval, int batch) {
        return new BrokerProperties("broker", "localhost", 0, Duration.ofSeconds(1),
                Duration.ofSeconds(30), 64, java.util.List.of("broker"), null,
                Duration.ofSeconds(30), interval, batch);
    }

    @Test
    void leaseDurationDefaultsAndRejectsInvalidMillisecondRange() {
        assertEquals(Duration.ofSeconds(30), new BrokerProperties("broker", "localhost", 0,
                Duration.ofSeconds(1)).getLeaseDuration());
        for (Duration invalid : new Duration[]{null, Duration.ZERO, Duration.ofNanos(1),
                Duration.ofMillis(-1), Duration.ofSeconds(Long.MAX_VALUE)}) {
            assertThrows(IllegalArgumentException.class, () -> new BrokerProperties("broker", "localhost", 0,
                    Duration.ofSeconds(1), Duration.ofSeconds(30), 64, java.util.List.of("broker"), null, invalid));
        }
        BrokerProperties configured = new BrokerProperties("broker", "localhost", 0, Duration.ofSeconds(1),
                Duration.ofSeconds(30), 64, java.util.List.of("broker"), null, Duration.ofMillis(17));
        assertEquals(Duration.ofMillis(17), configured.getLeaseDuration());
    }
    @Test
    void stableIdentityIsMandatoryAndClusterDefaultsAreExplicit() {
        assertThrows(IllegalArgumentException.class, () -> new BrokerProperties(null, "localhost", 0, Duration.ofSeconds(1)));
        BrokerProperties properties = new BrokerProperties("broker", "localhost", 0, Duration.ofSeconds(1));
        assertEquals(64, properties.getBucketCount());
        assertEquals(java.util.List.of("broker"), properties.getInitialBrokerIds());
    }

    @Test
    void validatesTheInitialBrokerListBeforeNormalizingIt() {
        assertThrows(IllegalArgumentException.class, () -> new BrokerProperties("a", "localhost", 0,
                Duration.ofSeconds(1), Duration.ofSeconds(1), 64, java.util.Arrays.asList("a", null), null));
        assertThrows(IllegalArgumentException.class, () -> new BrokerProperties("a", "localhost", 0,
                Duration.ofSeconds(1), Duration.ofSeconds(1), 0, java.util.List.of("a"), null));
    }
    @Test
    void rejectsInvalidIdentityPortAndTimeoutBeforeStartingThreads() {
        assertThrows(IllegalArgumentException.class, () -> new BrokerProperties("", "localhost", 1, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> new BrokerProperties("broker", "localhost", 65536, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> new BrokerProperties("broker", "localhost", 1, Duration.ZERO));
        BrokerProperties valid = new BrokerProperties("broker", "localhost", 0, Duration.ofSeconds(1));
        assertEquals(0, valid.getRpcPort());
        assertEquals("broker", valid.getId());
        assertEquals(Duration.ofSeconds(30), valid.getStopConfirmationTimeout());
    }

    @Test
    void stopConfirmationTimeoutCanBeConfiguredAndMustBePositive() {
        BrokerProperties configured = new BrokerProperties("broker", "localhost", 1,
                Duration.ofSeconds(1), Duration.ofSeconds(7));

        assertEquals(Duration.ofSeconds(7), configured.getStopConfirmationTimeout());
        assertThrows(IllegalArgumentException.class, () -> new BrokerProperties("broker", "localhost", 1,
                Duration.ofSeconds(1), Duration.ZERO));
    }
}
