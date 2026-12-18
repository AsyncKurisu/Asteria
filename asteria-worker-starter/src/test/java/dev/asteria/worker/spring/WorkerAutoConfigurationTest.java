package dev.asteria.worker.spring;

import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.HeartbeatAck;
import dev.asteria.protocol.payload.RegisterAck;
import dev.asteria.remote.RpcServer;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.TaskContext;
import dev.asteria.worker.TaskExecutor;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class WorkerAutoConfigurationTest {
    @Test
    void scansJdkProxyAndRegistersUsingApplicationFallback() throws Exception {
        for (boolean classProxy : new boolean[]{false, true}) {
            AtomicInteger calls = new AtomicInteger();
            ProxyFactory factory = new ProxyFactory(new OrdersExecutor());
            factory.setProxyTargetClass(classProxy);
            factory.addAdvice((MethodInterceptor) invocation -> {
                if (invocation.getMethod().getName().equals("execute")) {
                    calls.incrementAndGet();
                }
                return invocation.proceed();
            });
            TaskExecutor proxy = (TaskExecutor) factory.getProxy();
            try (RpcServer server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), (connection, request) -> {
                if (request.getType() == MessageType.REGISTER) {
                    var registration = (dev.asteria.protocol.payload.Register) request.getPayload();
                    assertEquals("orders-app", registration.getAppName());
                    assertEquals("spring-worker", registration.getWorkerId());
                    return CompletableFuture.completedFuture(new RegisterAck(true, null, "app", "broker"));
                }
                return CompletableFuture.completedFuture(new HeartbeatAck(true, null));
            })) {
                server.start();
                try (AnnotationConfigApplicationContext context = configured(server.address().getPort())) {
                    context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("metrics",
                            Map.of("asteria.metrics.enabled", "true", "asteria.metrics.port", "0")));
                    context.registerBean("orders", TaskExecutor.class, () -> proxy);
                    context.refresh();
                    ExecutorRegistry registry = context.getBean(ExecutorRegistry.class);
                    assertSame(proxy, registry.find("orders").orElseThrow());
                    registry.find("orders").orElseThrow().execute(new TaskContext("task", "job", java.util.UUID.randomUUID().toString(), 1, null));
                    assertEquals(1, calls.get());
                    assertEquals(2, context.getBean(WorkerContext.class).getQueueCapacity());
                    int port = context.getBean(dev.asteria.common.metrics.Telemetry.class).port();
                    try (var stream = java.net.URI.create("http://127.0.0.1:" + port + "/metrics").toURL().openStream()) {
                        assertTrue(new String(stream.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8)
                                .contains("asteria_worker_queue_capacity{role=\"worker\"} 2.0"));
                    }
                    WorkerRuntime runtime = context.getBean(WorkerRuntime.class);
                    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                    while (runtime.registeredBrokerCount() != 1 && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    assertEquals(1, runtime.registeredBrokerCount());
                }
            }
        }
    }

    @Test
    void duplicateNameFailsBeforeRuntimeCreation() {
        try (AnnotationConfigApplicationContext context = configured(12345)) {
            context.registerBean("first", OrdersExecutor.class);
            context.registerBean("second", OrdersExecutor.class);
            RuntimeException failure = assertThrows(RuntimeException.class, context::refresh);
            assertTrue(rootCause(failure).getMessage().contains("Duplicate executor name"));
        }
    }

    @Test
    void disabledDoesNotRequireApplicationOrExecutors() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test",
                    Map.of("asteria.worker.enabled", "false")));
            context.register(WorkerAutoConfiguration.class);
            context.refresh();
            assertTrue(context.getBeansOfType(WorkerRuntime.class).isEmpty());
        }
    }

    @Test
    void invalidQueueFailsStartup() {
        try (AnnotationConfigApplicationContext context = configured(12345)) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("invalid",
                    Map.of("asteria.worker.queue-capacity", "-1")));
            context.registerBean("executor", OrdersExecutor.class);
            assertThrows(RuntimeException.class, context::refresh);
        }
    }

    @Test
    void defaultNameUsesTargetClassAndExplicitNameIsPreserved() {
        try (AnnotationConfigApplicationContext context = configured(12345)) {
            ProxyFactory factory = new ProxyFactory(new DefaultExecutor());
            TaskExecutor defaultProxy = (TaskExecutor) factory.getProxy();
            TaskExecutor named = new DefaultExecutor() {
                @Override
                public String name() {
                    return "explicit";
                }
            };
            context.registerBean("default", TaskExecutor.class, () -> defaultProxy);
            context.registerBean("named", TaskExecutor.class, () -> named);
            context.refresh();
            ExecutorRegistry registry = context.getBean(ExecutorRegistry.class);
            assertSame(defaultProxy, registry.find(DefaultExecutor.class.getName()).orElseThrow());
            assertSame(named, registry.find("explicit").orElseThrow());
        }
    }

    @Test
    void missingExecutorsAndMalformedBrokerFailStartup() {
        try (AnnotationConfigApplicationContext empty = configured(12345)) {
            assertThrows(RuntimeException.class, empty::refresh);
        }
        try (AnnotationConfigApplicationContext invalid = configured(12345)) {
            invalid.getEnvironment().getPropertySources().addFirst(new MapPropertySource("invalid-broker",
                    Map.of("asteria.worker.brokers[0]", "host:1234/path")));
            invalid.registerBean("executor", OrdersExecutor.class);
            assertThrows(RuntimeException.class, invalid::refresh);
        }
    }

    private static AnnotationConfigApplicationContext configured(int port) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        Map<String, Object> properties = new HashMap<>();
        properties.put("spring.application.name", "orders-app");
        properties.put("asteria.worker.worker-id", "spring-worker");
        properties.put("asteria.worker.brokers[0]", "127.0.0.1:" + port);
        properties.put("asteria.worker.max-concurrency", "2");
        properties.put("asteria.worker.queue-capacity", "0");
        properties.put("asteria.worker.heartbeat-interval", "50ms");
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        context.register(WorkerAutoConfiguration.class);
        return context;
    }

    private static Throwable rootCause(Throwable error) {
        while (error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    @AsteriaExecutor("orders")
    static class OrdersExecutor implements TaskExecutor {
        @Override
        public void execute(TaskContext context) {
        }
    }

    static class DefaultExecutor implements TaskExecutor {
        @Override
        public void execute(TaskContext context) {
        }
    }
}
