package dev.asteria.worker.spring;

import dev.asteria.common.metrics.Telemetry;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.TaskExecutor;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.aop.scope.ScopedProxyUtils;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;

import java.net.InetSocketAddress;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** Scans executor interface Beans, retaining proxies, before starting outbound registration. */
@AutoConfiguration
@EnableConfigurationProperties(WorkerProperties.class)
@ConditionalOnProperty(prefix = "asteria.worker", name = "enabled", havingValue = "true", matchIfMissing = true)
public class WorkerAutoConfiguration {
    @Bean
    ExecutorRegistry executorRegistry(ListableBeanFactory beans) {
        Map<String, TaskExecutor> executors = new LinkedHashMap<>();
        for (String beanName : beans.getBeanNamesForType(TaskExecutor.class)) {
            if (ScopedProxyUtils.isScopedTarget(beanName)) {
                continue;
            }
            TaskExecutor executor = beans.getBean(beanName, TaskExecutor.class);
            Class<?> targetType = AopProxyUtils.ultimateTargetClass(executor);
            AsteriaExecutor annotation = AnnotatedElementUtils.findMergedAnnotation(targetType, AsteriaExecutor.class);
            String name = annotation == null ? executorName(executor, targetType) : annotation.value();
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Executor name is required: " + beanName);
            }
            if (executors.putIfAbsent(name, executor) != null) {
                throw new IllegalArgumentException("Duplicate executor name: " + name);
            }
        }
        return new ExecutorRegistry(executors);
    }

    private static String executorName(TaskExecutor executor, Class<?> targetType) {
        try {
            return targetType.getMethod("name").getDeclaringClass() == TaskExecutor.class
                    ? targetType.getName() : executor.name();
        } catch (NoSuchMethodException impossible) {
            throw new IllegalStateException("Executor must implement its naming contract", impossible);
        }
    }

    @Bean(destroyMethod = "close")
    Telemetry workerTelemetry(WorkerProperties properties, Environment environment) {
        return Telemetry.open(false, properties.getWorkerId(), environment::getProperty);
    }

    @Bean(destroyMethod = "close")
    WorkerContext workerContext(ExecutorRegistry executors, WorkerProperties properties, Telemetry workerTelemetry) {
        return new WorkerContext(executors, properties.getMaxConcurrency(), properties.getQueueCapacity(), workerTelemetry);
    }

    @Bean(destroyMethod = "close")
    WorkerRuntime workerRuntime(WorkerContext context, WorkerProperties properties, Environment environment) {
        String application = properties.getApplicationName();
        if (application == null || application.isBlank()) {
            application = environment.getProperty("spring.application.name");
        }
        String workerId = properties.getWorkerId() == null ? UUID.randomUUID().toString() : properties.getWorkerId();
        return new WorkerRuntime(workerId, application, properties.getHost(), properties.getPort(), properties.getTags(),
                context, properties.getBrokers().stream().map(WorkerAutoConfiguration::brokerAddress).toList(),
                properties.getHeartbeatInterval(), properties.getReconnectInterval(), properties.getRequestTimeout(),
                properties.getReportMaxAttempts(), properties.getReportRetryInterval(), properties.getLeaseRenewRatio());
    }

    private static InetSocketAddress brokerAddress(String address) {
        URI uri = URI.create("tcp://" + address);
        if (uri.getHost() == null || uri.getPort() < 1 || uri.getPort() > 65535 || uri.getUserInfo() != null
                || uri.getQuery() != null || uri.getFragment() != null || !uri.getPath().isEmpty()) {
            throw new IllegalArgumentException("Broker must be host:port: " + address);
        }
        return new InetSocketAddress(uri.getHost(), uri.getPort());
    }

    @Bean
    SmartLifecycle workerLifecycle(WorkerRuntime runtime) {
        return new SmartLifecycle() {
            private volatile boolean running;

            @Override
            public void start() {
                runtime.start();
                running = true;
            }

            @Override
            public void stop() {
                running = false;
                runtime.close();
            }

            @Override
            public boolean isRunning() {
                return running;
            }
        };
    }
}
