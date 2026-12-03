package dev.asteria.worker.spring;

import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Outbound Worker configuration. The port is metadata, not a listening socket. */
@ConfigurationProperties("asteria.worker")
public final class WorkerProperties {
    private final String applicationName;
    private final String workerId;
    private final String host;
    private final int port;
    private final List<String> brokers;
    private final Map<String, Set<String>> tags;
    private final int maxConcurrency;
    private final int queueCapacity;
    private final Duration heartbeatInterval;
    private final Duration reconnectInterval;
    private final Duration requestTimeout;
    private final int reportMaxAttempts;
    private final Duration reportRetryInterval;
    private final double leaseRenewRatio;

    public WorkerProperties(
            String applicationName,
            String workerId,
            @DefaultValue("localhost") String host,
            @DefaultValue("0") int port,
            List<String> brokers,
            Map<String, Set<String>> tags,
            @DefaultValue("4") int maxConcurrency,
            @DefaultValue("0") int queueCapacity,
            @DefaultValue("3s") Duration heartbeatInterval,
            @DefaultValue("3s") Duration reconnectInterval,
            @DefaultValue("3s") Duration requestTimeout,
            @DefaultValue("5") int reportMaxAttempts,
            @DefaultValue("1s") Duration reportRetryInterval) {
        this(applicationName, workerId, host, port, brokers, tags, maxConcurrency, queueCapacity,
                heartbeatInterval, reconnectInterval, requestTimeout, reportMaxAttempts, reportRetryInterval,
                1.0 / 3.0);
    }

    @ConstructorBinding
    public WorkerProperties(String applicationName, String workerId, @DefaultValue("localhost") String host,
                            @DefaultValue("0") int port, List<String> brokers, Map<String, Set<String>> tags,
                            @DefaultValue("4") int maxConcurrency, @DefaultValue("0") int queueCapacity,
                            @DefaultValue("3s") Duration heartbeatInterval,
                            @DefaultValue("3s") Duration reconnectInterval,
                            @DefaultValue("3s") Duration requestTimeout,
                            @DefaultValue("5") int reportMaxAttempts,
                            @DefaultValue("1s") Duration reportRetryInterval,
                            @DefaultValue("0.3333333333333333") double leaseRenewRatio) {
        if (!Double.isFinite(leaseRenewRatio) || leaseRenewRatio <= 0 || leaseRenewRatio >= 1) {
            throw new IllegalArgumentException("Lease renewal ratio must be finite and strictly between zero and one");
        }
        this.leaseRenewRatio = leaseRenewRatio;
        brokers = brokers == null ? List.of() : List.copyOf(brokers);
        tags = tags == null ? Map.of() : Map.copyOf(tags);
        this.applicationName = applicationName;
        this.workerId = workerId;
        this.host = host;
        this.port = port;
        this.brokers = brokers;
        this.tags = tags;
        this.maxConcurrency = maxConcurrency;
        this.queueCapacity = queueCapacity;
        this.heartbeatInterval = heartbeatInterval;
        this.reconnectInterval = reconnectInterval;
        this.requestTimeout = requestTimeout;
        if (reportMaxAttempts < 1 || reportRetryInterval == null || reportRetryInterval.isNegative()) {
            throw new IllegalArgumentException("Report retry attempts must be positive and interval nonnegative");
        }
        this.reportMaxAttempts = reportMaxAttempts;
        this.reportRetryInterval = reportRetryInterval;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public List<String> getBrokers() {
        return brokers;
    }

    public Map<String, Set<String>> getTags() {
        return tags;
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public int getQueueCapacity() {
        return queueCapacity;
    }

    public Duration getHeartbeatInterval() {
        return heartbeatInterval;
    }

    public Duration getReconnectInterval() {
        return reconnectInterval;
    }

    public Duration getRequestTimeout() {
        return requestTimeout;
    }

    public int getReportMaxAttempts() {
        return reportMaxAttempts;
    }

    public Duration getReportRetryInterval() {
        return reportRetryInterval;
    }

    public double getLeaseRenewRatio() {
        return leaseRenewRatio;
    }
}
