package dev.asteria.example;

import dev.asteria.common.json.Json;
import dev.asteria.worker.TaskContext;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.WorkerRuntime;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;

import java.net.ServerSocket;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EchoExecutorTest {
    @Test
    void applicationDiscoversEchoThroughStarterAndClosesItsResources() throws Exception {
        int unavailablePort;
        try (ServerSocket reservation = new ServerSocket(0)) {
            unavailablePort = reservation.getLocalPort();
        }
        WorkerRuntime runtime;
        try (var context = SpringApplication.run(ExampleWorkerApplication.class,
                "--spring.main.web-application-type=none", "--asteria.worker.worker-id=example-smoke",
                "--asteria.worker.application-name=example-smoke", "--asteria.worker.brokers=127.0.0.1:" + unavailablePort,
                "--asteria.worker.reconnect-interval=100ms")) {
            assertTrue(context.getBean(ExecutorRegistry.class).names().contains("echo"));
            runtime = context.getBean(WorkerRuntime.class);
            assertEquals(0, runtime.registeredBrokerCount());
        }
        assertEquals(0, runtime.registeredBrokerCount());
    }

    @Test
    void echoesInputAndActualProcessIdentity() {
        TaskContext context = new TaskContext("task", "job", java.util.UUID.randomUUID().toString(),
                2, Json.tree(Map.of("message", "hello")), "run-42");
        new EchoExecutor("example-worker").execute(context);
        assertEquals("example-worker", context.getResult().path("workerId").asText());
        assertEquals(ProcessHandle.current().pid(), context.getResult().path("pid").asLong());
        assertEquals("hello", context.getResult().path("input").path("message").asText());
        assertEquals(context.getExecutionId(), context.getResult().path("executionId").asText());
        assertEquals(2, context.getResult().path("attemptNo").asInt());
        assertEquals("task", context.getResult().path("taskId").asText());
        assertEquals("job", context.getResult().path("jobId").asText());
        assertEquals("run-42", context.getResult().path("runId").asText());

        TaskContext noInput = new TaskContext("empty-task", "job", java.util.UUID.randomUUID().toString(), 1, null);
        new EchoExecutor("example-worker").execute(noInput);
        assertTrue(noInput.getResult().path("input").isMissingNode());
        assertTrue(noInput.getResult().path("runId").isMissingNode());
    }
}
