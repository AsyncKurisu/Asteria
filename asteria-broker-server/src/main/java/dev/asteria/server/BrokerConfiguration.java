package dev.asteria.server;

import dev.asteria.broker.task.TaskService;
import dev.asteria.common.metrics.Telemetry;
import dev.asteria.broker.task.RecoveryScanner;
import dev.asteria.broker.trigger.TriggerService;
import dev.asteria.broker.trigger.ScheduleService;
import dev.asteria.broker.workflow.WorkflowService;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.JdbcRegistrationStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.JdbcBucketOwnershipRepository;
import dev.asteria.broker.cluster.BucketLeaseManager;
import dev.asteria.broker.cluster.BrokerFailoverScanner;
import org.springframework.boot.autoconfigure.flyway.FlywayConfigurationCustomizer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({BrokerProperties.class, AdaptiveSchedulerProperties.class,
        AdmissionSchedulerProperties.class})
public class BrokerConfiguration {
    /** Bounds pool acquisition before Flyway or the Broker session first uses the shared pool. */
    @Bean
    static org.springframework.beans.factory.config.BeanPostProcessor brokerPoolBounds(
            org.springframework.beans.factory.ObjectProvider<BrokerProperties> properties) {
        return new org.springframework.beans.factory.config.BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof com.zaxxer.hikari.HikariDataSource pool) {
                    configureControlPool(pool, properties.getObject().getBucketRenewInterval());
                }
                return bean;
            }
        };
    }

    static void configureControlPool(com.zaxxer.hikari.HikariDataSource pool, Duration renewInterval) {
        long intervalMillis = renewInterval.toMillis();
        long acquisitionMillis = Math.max(250, Math.min(1000, intervalMillis / 2));
        if (pool.getHikariPoolMXBean() != null && pool.getConnectionTimeout() > acquisitionMillis) {
            throw new IllegalStateException("Started Broker connection pool exceeds the acquisition timeout bound");
        }
        pool.setConnectionTimeout(Math.min(pool.getConnectionTimeout(), acquisitionMillis));
        if (pool.getHikariPoolMXBean() == null) {
            setDefaultDriverTimeout(pool, "connectTimeout", intervalMillis);
        }
    }

    private static void setDefaultDriverTimeout(com.zaxxer.hikari.HikariDataSource pool, String name, long intervalMillis) {
        String url = pool.getJdbcUrl();
        boolean suppliedInUrl = url != null && java.util.regex.Pattern.compile(
                "(?i)(?:[?&;])" + name + "=").matcher(url).find();
        boolean suppliedAsProperty = pool.getDataSourceProperties().keySet().stream()
                .anyMatch(key -> name.equalsIgnoreCase(String.valueOf(key)));
        if (!suppliedInUrl && !suppliedAsProperty) {
            pool.addDataSourceProperty(name, Long.toString(Math.min(intervalMillis, Integer.MAX_VALUE)));
        }
    }

    @Bean(destroyMethod = "close")
    Telemetry brokerTelemetry(BrokerProperties properties, org.springframework.core.env.Environment environment) {
        return Telemetry.open(true, properties.getId(), environment::getProperty);
    }

    @Bean
    Clock brokerClock() {
        return Clock.systemUTC();
    }

    @Bean
    @DependsOnDatabaseInitialization
    dev.asteria.storage.JdbcTaskQueryStore taskQueryStore(DataSource source) {
        return new dev.asteria.storage.JdbcTaskQueryStore(source);
    }

    @Bean
    FlywayConfigurationCustomizer clusterMigration(BrokerProperties properties) {
        return configuration -> configuration.placeholders(java.util.Map.of(
                "bucketCount", Integer.toString(properties.getBucketCount())));
    }

    @Bean
    @DependsOnDatabaseInitialization
    JdbcBucketStore bucketStore(DataSource source, BrokerProperties properties,
                                dev.asteria.storage.RebalanceMigrationPolicy policy, Telemetry brokerTelemetry) {
        return new JdbcBucketStore(source, properties.getBucketLeaseDuration(), policy, brokerTelemetry);
    }

    @Bean
    dev.asteria.storage.RebalanceMigrationPolicy rebalanceMigrationPolicy(BrokerProperties properties) {
        return new dev.asteria.storage.RebalanceMigrationPolicy(properties.getRebalanceMaxConcurrentMigrations(),
                properties.getRebalanceBatchSize(), properties.getRebalanceMigrationInterval(),
                properties.getRebalanceDrainTimeout(), properties.getRebalanceMaxMigrationAttempts(),
                properties.getRebalanceRetryDelay(), bound -> bound == 0 ? 0 :
                java.util.concurrent.ThreadLocalRandom.current().nextLong(bound + 1));
    }

    @Bean(destroyMethod = "close")
    RebalanceController rebalanceController(dev.asteria.storage.JdbcRebalanceStore rebalance,
            JdbcBucketStore buckets, BrokerSession session, BucketLeaseManager manager, TaskService tasks,
            BrokerProperties properties, dev.asteria.storage.RebalanceMigrationPolicy policy) {
        return new RebalanceController(rebalance, buckets, session, manager, tasks.activity(), properties, policy);
    }

    @Bean
    dev.asteria.storage.JdbcRebalanceStore rebalanceStore(DataSource source) {
        return new dev.asteria.storage.JdbcRebalanceStore(source);
    }

    @Bean(destroyMethod = "close")
    BrokerSession brokerSession(JdbcBucketStore buckets, BrokerProperties properties,
                                org.springframework.core.env.Environment environment,
                                AdmissionSchedulerProperties admission) {
        String address = properties.getHttpAddress() == null
                ? "http://127.0.0.1:" + environment.getProperty("server.port", "8081")
                : properties.getHttpAddress();
        BrokerSession session = buckets.openSession(properties.getId(), address);
        try {
            buckets.initializeForSession(properties.getBucketCount(), properties.getInitialBrokerIds(), session,
                    admission.getMaxDelayedTasks());
            return session;
        } catch (RuntimeException failure) {
            session.close();
            throw failure;
        }
    }

    @Bean(destroyMethod = "close")
    BucketLeaseManager bucketLeaseManager(JdbcBucketOwnershipRepository ownership, BrokerSession session,
                                         BrokerProperties properties, Telemetry brokerTelemetry) {
        BucketLeaseManager manager = new BucketLeaseManager(ownership,
                session, properties.getBucketRenewInterval(), properties.getBucketRenewBatchSize());
        brokerTelemetry.gauge("owned.bucket.count", manager::observedOwnedBuckets);
        return manager;
    }

    @Bean
    JdbcBucketOwnershipRepository bucketOwnershipRepository(DataSource source, BrokerProperties properties,
                                                               Telemetry brokerTelemetry) {
        return new JdbcBucketOwnershipRepository(source, properties.getBucketLeaseDuration(),
                properties.getBucketRenewInterval(), brokerTelemetry);
    }

    @Bean(destroyMethod = "close")
    BrokerFailoverScanner brokerFailoverScanner(JdbcBucketOwnershipRepository ownership, BrokerSession session,
                                                BucketLeaseManager manager, BrokerProperties properties) {
        return new BrokerFailoverScanner(ownership, session, manager, properties.getFailoverScanInterval(),
                properties.getFailoverBatchSize(), properties.getFailoverMaxConcurrentClaims());
    }

    @Bean
    JdbcTaskStore taskStore(DataSource source, BrokerProperties properties, BrokerSession session,
                            BucketLeaseManager authorization, AdmissionSchedulerProperties admission,
                            Telemetry brokerTelemetry) {
        if (brokerTelemetry.experiment() != null && source instanceof com.zaxxer.hikari.HikariDataSource pool) {
            var acquired = new java.util.concurrent.atomic.LongAdder();
            var count = new java.util.concurrent.atomic.LongAdder();
            pool.setMetricsTrackerFactory((name, stats) -> new com.zaxxer.hikari.metrics.IMetricsTracker() {
                @Override
                public void recordConnectionAcquiredNanos(long elapsed) {
                    acquired.add(elapsed);
                    count.increment();
                }
            });
            brokerTelemetry.gauge("pool.acquire.nanos", acquired::sum);
            brokerTelemetry.gauge("pool.acquisitions", count::sum);
            brokerTelemetry.gauge("pool.active", () -> pool.getHikariPoolMXBean().getActiveConnections());
            brokerTelemetry.gauge("pool.idle", () -> pool.getHikariPoolMXBean().getIdleConnections());
            brokerTelemetry.gauge("pool.waiting", () -> pool.getHikariPoolMXBean().getThreadsAwaitingConnection());
        }
        return new JdbcTaskStore(source, session, authorization, properties.getLeaseDuration(),
                admission.settings().isEnabled(), admission.getMaxDelayCount(), brokerTelemetry);
    }

    @Bean(destroyMethod = "close")
    WorkerRegistry workerRegistry(DataSource source, BrokerProperties properties, BrokerSession session) {
        return new WorkerRegistry(properties.getId(), new JdbcRegistrationStore(source, session), Clock.systemUTC(),
                Duration.ofSeconds(10), Duration.ofSeconds(1));
    }

    @Bean(destroyMethod = "close")
    TaskService taskService(JdbcTaskStore store, WorkerRegistry registry, BrokerProperties properties,
                            AdaptiveSchedulerProperties adaptive, AdmissionSchedulerProperties admission,
                            dev.asteria.broker.task.AdmissionMetrics metrics) {
        return new TaskService(store, registry, Clock.systemUTC(), properties.getRequestTimeout(),
                properties.getStopConfirmationTimeout(), adaptive.settings(), admission.settings(), admission.delaySettings(),
                metrics);
    }

    @Bean
    dev.asteria.broker.task.AdmissionMetrics admissionMetrics() {
        return new dev.asteria.broker.task.AdmissionMetrics();
    }

    @Bean(destroyMethod = "close")
    RecoveryScanner recoveryScanner(JdbcTaskStore store, TaskService tasks, BrokerProperties properties) {
        return new RecoveryScanner(store, tasks.activity(), properties.getRecoveryScanInterval(),
                properties.getRecoveryBatchSize());
    }

    @Bean
    TriggerService triggerService(JdbcTaskStore store, TaskService tasks) {
        return new TriggerService(store, tasks, Clock.systemUTC());
    }

    @Bean
    WorkflowService workflowService(JdbcTaskStore store) {
        return new WorkflowService(store, Clock.systemUTC());
    }

    @Bean(destroyMethod = "close")
    @DependsOnDatabaseInitialization
    ScheduleService scheduleService(JdbcTaskStore store, TaskService tasks) {
        return new ScheduleService(store, tasks, Clock.systemUTC());
    }

    @Bean(destroyMethod = "close")
    RpcServer rpcServer(TaskService tasks, BrokerProperties properties) {
        return new RpcServer(new InetSocketAddress(properties.getRpcHost(), properties.getRpcPort()), tasks);
    }

    @Bean(destroyMethod = "stop")
    BrokerRuntime brokerRuntime(BrokerProperties properties, BrokerSession session, JdbcBucketStore buckets,
                                JdbcTaskStore store, TaskService tasks, ScheduleService schedules, RpcServer rpc,
                                org.springframework.core.env.Environment environment, RecoveryScanner recovery,
                                BucketLeaseManager manager, BrokerFailoverScanner failover,
                                dev.asteria.storage.JdbcRebalanceStore rebalance, RebalanceController controller) {
        String address = properties.getHttpAddress() == null
                ? "http://127.0.0.1:" + environment.getProperty("server.port", "8081") : properties.getHttpAddress();
        return new BrokerRuntime(properties, session, buckets, store, tasks, schedules, rpc, address, recovery, manager, failover, rebalance, controller);
    }

    @Bean
    org.springframework.context.ApplicationListener<org.springframework.boot.context.event.ApplicationReadyEvent>
    brokerAddress(BrokerRuntime runtime, BrokerProperties properties) {
        return event -> {
            if (event.getApplicationContext()
                    instanceof org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext web) {
                String address = properties.getHttpAddress() == null
                        ? "http://127.0.0.1:" + web.getWebServer().getPort() : properties.getHttpAddress();
                runtime.applicationReady(address);
            }
        };
    }
}
