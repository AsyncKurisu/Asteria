package dev.asteria.server;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

import java.time.Duration;
import java.util.List;

/** Stable Broker identity, cluster initialization and TCP listener configuration. */
@ConfigurationProperties("asteria.broker")
public final class BrokerProperties {
    private final String id;
    private final String rpcHost;
    private final int rpcPort;
    private final Duration requestTimeout;
    private final Duration stopConfirmationTimeout;
    private final int bucketCount;
    private final List<String> initialBrokerIds;
    private final String httpAddress;
    private final Duration leaseDuration;
    private final Duration recoveryScanInterval;
    private final int recoveryBatchSize;
    private final Duration bucketLeaseDuration;
    private final Duration bucketRenewInterval;
    private final int bucketRenewBatchSize;
    private final boolean failoverEnabled;
    private final Duration failoverScanInterval;
    private final int failoverBatchSize;
    private final int failoverMaxConcurrentClaims;

    private final boolean rebalanceEnabled;
    private final Duration rebalanceCheckInterval;
    private final Duration rebalanceLeaseDuration;
    private final Duration rebalanceRenewInterval;
    private final Duration rebalanceMembershipStableDuration;
    private final int rebalanceMaxConcurrentMigrations;
    private final int rebalanceBatchSize;
    private final Duration rebalanceMigrationInterval;
    private final Duration rebalanceDrainTimeout;
    private final int rebalanceMaxMigrationAttempts;
    private final Duration rebalanceRetryDelay;

    public BrokerProperties(String id, String rpcHost, int rpcPort, Duration requestTimeout) {
        this(id, rpcHost, rpcPort, requestTimeout, Duration.ofSeconds(30));
    }

    public BrokerProperties(String id, String rpcHost, int rpcPort, Duration requestTimeout,
                            Duration stopConfirmationTimeout) {
        this(id, rpcHost, rpcPort, requestTimeout, stopConfirmationTimeout, 64, null, null);
    }

    public BrokerProperties(String id,
                            @DefaultValue("127.0.0.1") String rpcHost,
                            @DefaultValue("9081") int rpcPort,
                            @DefaultValue("3s") Duration requestTimeout,
                            @DefaultValue("30s") Duration stopConfirmationTimeout,
                            @DefaultValue("64") int bucketCount, List<String> initialBrokerIds, String httpAddress) {
        this(id, rpcHost, rpcPort, requestTimeout, stopConfirmationTimeout, bucketCount, initialBrokerIds,
                httpAddress, Duration.ofSeconds(30));
    }

    public BrokerProperties(String id, @DefaultValue("127.0.0.1") String rpcHost,
                            @DefaultValue("9081") int rpcPort, @DefaultValue("3s") Duration requestTimeout,
                            @DefaultValue("30s") Duration stopConfirmationTimeout,
                            @DefaultValue("64") int bucketCount, List<String> initialBrokerIds,
                            String httpAddress, @DefaultValue("30s") Duration leaseDuration) {
        this(id, rpcHost, rpcPort, requestTimeout, stopConfirmationTimeout, bucketCount, initialBrokerIds,
                httpAddress, leaseDuration, Duration.ofMillis(500), 100);
    }

    public BrokerProperties(String id, @DefaultValue("127.0.0.1") String rpcHost,
                            @DefaultValue("9081") int rpcPort, @DefaultValue("3s") Duration requestTimeout,
                            @DefaultValue("30s") Duration stopConfirmationTimeout,
                            @DefaultValue("64") int bucketCount, List<String> initialBrokerIds,
                            String httpAddress, @DefaultValue("30s") Duration leaseDuration,
                            @DefaultValue("500ms") Duration recoveryScanInterval,
                            @DefaultValue("100") int recoveryBatchSize) {
        this(id, rpcHost, rpcPort, requestTimeout, stopConfirmationTimeout, bucketCount, initialBrokerIds,
                httpAddress, leaseDuration, recoveryScanInterval, recoveryBatchSize,
                Duration.ofSeconds(30), Duration.ofSeconds(10), 8);
    }

    public BrokerProperties(String id, @DefaultValue("127.0.0.1") String rpcHost,
                            @DefaultValue("9081") int rpcPort, @DefaultValue("3s") Duration requestTimeout,
                            @DefaultValue("30s") Duration stopConfirmationTimeout,
                            @DefaultValue("64") int bucketCount, List<String> initialBrokerIds,
                            String httpAddress, @DefaultValue("30s") Duration leaseDuration,
                            @DefaultValue("500ms") Duration recoveryScanInterval,
                            @DefaultValue("100") int recoveryBatchSize,
                            @DefaultValue("30s") Duration bucketLeaseDuration,
                            @DefaultValue("10s") Duration bucketRenewInterval,
                            @DefaultValue("8") int bucketRenewBatchSize) {
        this(id, rpcHost, rpcPort, requestTimeout, stopConfirmationTimeout, bucketCount,
                initialBrokerIds, httpAddress, leaseDuration, recoveryScanInterval, recoveryBatchSize,
                bucketLeaseDuration, bucketRenewInterval, bucketRenewBatchSize,
                true, Duration.ofSeconds(1), 8, 2);
    }

    public BrokerProperties(String id, @DefaultValue("127.0.0.1") String rpcHost,
                            @DefaultValue("9081") int rpcPort, @DefaultValue("3s") Duration requestTimeout,
                            @DefaultValue("30s") Duration stopConfirmationTimeout,
                            @DefaultValue("64") int bucketCount, List<String> initialBrokerIds,
                            String httpAddress, @DefaultValue("30s") Duration leaseDuration,
                            @DefaultValue("500ms") Duration recoveryScanInterval,
                            @DefaultValue("100") int recoveryBatchSize,
                            @DefaultValue("30s") Duration bucketLeaseDuration,
                            @DefaultValue("10s") Duration bucketRenewInterval,
                            @DefaultValue("8") int bucketRenewBatchSize,
                            @DefaultValue("true") boolean failoverEnabled,
                            @DefaultValue("1s") Duration failoverScanInterval,
                            @DefaultValue("8") int failoverBatchSize,
                            @DefaultValue("2") int failoverMaxConcurrentClaims) {
        this(id, rpcHost, rpcPort, requestTimeout, stopConfirmationTimeout, bucketCount, initialBrokerIds,
                httpAddress, leaseDuration, recoveryScanInterval, recoveryBatchSize, bucketLeaseDuration,
                bucketRenewInterval, bucketRenewBatchSize, failoverEnabled, failoverScanInterval,
                failoverBatchSize, failoverMaxConcurrentClaims, true, Duration.ofSeconds(5),
                Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(30), 4, 2,
                Duration.ofSeconds(2), Duration.ofMinutes(5), 3, Duration.ofSeconds(5));
    }

    @ConstructorBinding
    public BrokerProperties(String id, @DefaultValue("127.0.0.1") String rpcHost,
                            @DefaultValue("9081") int rpcPort, @DefaultValue("3s") Duration requestTimeout,
                            @DefaultValue("30s") Duration stopConfirmationTimeout,
                            @DefaultValue("64") int bucketCount, List<String> initialBrokerIds,
                            String httpAddress, @DefaultValue("30s") Duration leaseDuration,
                            @DefaultValue("500ms") Duration recoveryScanInterval,
                            @DefaultValue("100") int recoveryBatchSize,
                            @DefaultValue("30s") Duration bucketLeaseDuration,
                            @DefaultValue("10s") Duration bucketRenewInterval,
                            @DefaultValue("8") int bucketRenewBatchSize,
                            @DefaultValue("true") boolean failoverEnabled,
                            @DefaultValue("1s") Duration failoverScanInterval,
                            @DefaultValue("8") int failoverBatchSize,
                            @DefaultValue("2") int failoverMaxConcurrentClaims,
                            @DefaultValue("true") boolean rebalanceEnabled,
                            @DefaultValue("5s") Duration rebalanceCheckInterval,
                            @DefaultValue("30s") Duration rebalanceLeaseDuration,
                            @DefaultValue("10s") Duration rebalanceRenewInterval,
                            @DefaultValue("30s") Duration rebalanceMembershipStableDuration,
                            @DefaultValue("4") int rebalanceMaxConcurrentMigrations,
                            @DefaultValue("2") int rebalanceBatchSize,
                            @DefaultValue("2s") Duration rebalanceMigrationInterval,
                            @DefaultValue("5m") Duration rebalanceDrainTimeout,
                            @DefaultValue("3") int rebalanceMaxMigrationAttempts,
                            @DefaultValue("5s") Duration rebalanceRetryDelay) {
        if (id == null || id.isBlank() || !id.equals(id.strip()) || id.length() > 128 || rpcHost == null || rpcHost.isBlank()
                || rpcPort < 0 || rpcPort > 65535 || requestTimeout == null || requestTimeout.toMillis() < 1
                || stopConfirmationTimeout == null || stopConfirmationTimeout.isNegative()
                || stopConfirmationTimeout.isZero()) {
            throw new IllegalArgumentException("Valid Broker identity, ports and positive timeouts are required");
        }
        this.id = id;
        this.rpcHost = rpcHost;
        this.rpcPort = rpcPort;
        this.requestTimeout = requestTimeout;
        this.stopConfirmationTimeout = stopConfirmationTimeout;
        if (bucketCount < 1) {
            throw new IllegalArgumentException("Bucket count must be positive");
        }
        this.bucketCount = bucketCount;
        List<String> configuredBrokerIds = initialBrokerIds == null ? List.of(id) : initialBrokerIds;
        if (configuredBrokerIds.isEmpty() || configuredBrokerIds.stream().anyMatch(value ->
                value == null || value.isBlank() || !value.equals(value.strip()) || value.length() > 128)) {
            throw new IllegalArgumentException("Initial Broker IDs must be nonblank stable identities");
        }
        this.initialBrokerIds = configuredBrokerIds.stream().distinct().sorted().toList();
        if (httpAddress != null) {
            java.net.URI address = java.net.URI.create(httpAddress);
            if (!List.of("http", "https").contains(address.getScheme()) || address.getHost() == null) {
                throw new IllegalArgumentException("Broker HTTP address must be absolute HTTP(S)");
            }
        }
        this.httpAddress = httpAddress;
        try {
            if (leaseDuration == null || leaseDuration.toMillis() < 1) {
                throw new IllegalArgumentException("Positive millisecond lease duration required");
            }
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Lease duration exceeds millisecond range", overflow);
        }
        this.leaseDuration = leaseDuration;
        try {
            if (recoveryScanInterval == null || recoveryScanInterval.toMillis() < 1) {
                throw new IllegalArgumentException("Recovery scan interval must be at least one millisecond");
            }
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Recovery scan interval exceeds millisecond range", overflow);
        }
        if (recoveryBatchSize < 1) {
            throw new IllegalArgumentException("Recovery batch size must be positive");
        }
        this.recoveryScanInterval = recoveryScanInterval;
        this.recoveryBatchSize = recoveryBatchSize;
        try {
            long intervalMillis = bucketRenewInterval.toMillis();
            long leaseMillis = bucketLeaseDuration.toMillis();
            if (intervalMillis < 1000 || leaseMillis < Math.multiplyExact(intervalMillis, 3)
                    || bucketRenewBatchSize < 1 || bucketRenewBatchSize > bucketCount) {
                throw new IllegalArgumentException("Invalid Bucket lease renewal configuration");
            }
            bucketRenewInterval.toNanos();
            bucketLeaseDuration.toNanos();
        } catch (ArithmeticException | NullPointerException invalid) {
            throw new IllegalArgumentException("Invalid Bucket lease renewal configuration", invalid);
        }
        this.bucketLeaseDuration = bucketLeaseDuration;
        this.bucketRenewInterval = bucketRenewInterval;
        this.bucketRenewBatchSize = bucketRenewBatchSize;
        try {
            if (failoverScanInterval == null || failoverScanInterval.toMillis() < 100
                    || failoverBatchSize < 1 || failoverBatchSize > bucketCount
                    || failoverMaxConcurrentClaims < 1 || failoverMaxConcurrentClaims > bucketCount) {
                throw new IllegalArgumentException("Invalid Broker failover scan configuration");
            }
            failoverScanInterval.toNanos();
        } catch (ArithmeticException invalid) {
            throw new IllegalArgumentException("Failover interval exceeds the supported range", invalid);
        }
        this.failoverEnabled = failoverEnabled;
        this.failoverScanInterval = failoverScanInterval;
        this.failoverBatchSize = failoverBatchSize;
        this.failoverMaxConcurrentClaims = failoverMaxConcurrentClaims;
        try {
            for (Duration value : List.of(rebalanceCheckInterval, rebalanceLeaseDuration,
                    rebalanceRenewInterval, rebalanceMembershipStableDuration, rebalanceMigrationInterval,
                    rebalanceDrainTimeout, rebalanceRetryDelay)) {
                if (value.toMillis() < 1) {
                    throw new IllegalArgumentException("Rebalance durations must be at least one millisecond");
                }
                value.toNanos();
                Math.addExact(System.currentTimeMillis(), value.toMillis());
            }
            if (rebalanceLeaseDuration.toMillis() < Math.multiplyExact(3, rebalanceRenewInterval.toMillis())
                    || rebalanceBatchSize < 1 || rebalanceMaxConcurrentMigrations < rebalanceBatchSize
                    || rebalanceMaxConcurrentMigrations > bucketCount || rebalanceMaxMigrationAttempts < 1) {
                throw new IllegalArgumentException("Invalid rebalance limits");
            }
        } catch (ArithmeticException | NullPointerException invalid) {
            throw new IllegalArgumentException("Invalid rebalance configuration", invalid);
        }
        this.rebalanceEnabled = rebalanceEnabled;
        this.rebalanceCheckInterval = rebalanceCheckInterval;
        this.rebalanceLeaseDuration = rebalanceLeaseDuration;
        this.rebalanceRenewInterval = rebalanceRenewInterval;
        this.rebalanceMembershipStableDuration = rebalanceMembershipStableDuration;
        this.rebalanceMaxConcurrentMigrations = rebalanceMaxConcurrentMigrations;
        this.rebalanceBatchSize = rebalanceBatchSize;
        this.rebalanceMigrationInterval = rebalanceMigrationInterval;
        this.rebalanceDrainTimeout = rebalanceDrainTimeout;
        this.rebalanceMaxMigrationAttempts = rebalanceMaxMigrationAttempts;
        this.rebalanceRetryDelay = rebalanceRetryDelay;
    }

    public String getId() {
        return id;
    }

    public String getRpcHost() {
        return rpcHost;
    }

    public int getRpcPort() {
        return rpcPort;
    }

    public Duration getRequestTimeout() {
        return requestTimeout;
    }

    public Duration getStopConfirmationTimeout() {
        return stopConfirmationTimeout;
    }

    public int getBucketCount() {
        return bucketCount;
    }

    public List<String> getInitialBrokerIds() {
        return initialBrokerIds;
    }

    public String getHttpAddress() {
        return httpAddress;
    }

    /** Duration of each granted execution lease. */
    public Duration getLeaseDuration() {
        return leaseDuration;
    }

    public Duration getRecoveryScanInterval() {
        return recoveryScanInterval;
    }

    public Duration getBucketLeaseDuration() {
        return bucketLeaseDuration;
    }

    public Duration getBucketRenewInterval() {
        return bucketRenewInterval;
    }

    public int getBucketRenewBatchSize() {
        return bucketRenewBatchSize;
    }

    public int getRecoveryBatchSize() {
        return recoveryBatchSize;
    }

    public boolean isFailoverEnabled() {
        return failoverEnabled;
    }

    public Duration getFailoverScanInterval() {
        return failoverScanInterval;
    }

    public int getFailoverBatchSize() {
        return failoverBatchSize;
    }

    public int getFailoverMaxConcurrentClaims() {
        return failoverMaxConcurrentClaims;
    }
    public boolean isRebalanceEnabled() {
        return rebalanceEnabled;
    }

    public Duration getRebalanceCheckInterval() {
        return rebalanceCheckInterval;
    }

    public Duration getRebalanceLeaseDuration() {
        return rebalanceLeaseDuration;
    }

    public Duration getRebalanceRenewInterval() {
        return rebalanceRenewInterval;
    }

    public Duration getRebalanceMembershipStableDuration() {
        return rebalanceMembershipStableDuration;
    }

    public int getRebalanceMaxConcurrentMigrations() {
        return rebalanceMaxConcurrentMigrations;
    }

    public int getRebalanceBatchSize() {
        return rebalanceBatchSize;
    }

    public Duration getRebalanceMigrationInterval() {
        return rebalanceMigrationInterval;
    }

    public Duration getRebalanceDrainTimeout() {
        return rebalanceDrainTimeout;
    }

    public int getRebalanceMaxMigrationAttempts() {
        return rebalanceMaxMigrationAttempts;
    }

    public Duration getRebalanceRetryDelay() {
        return rebalanceRetryDelay;
    }


}
