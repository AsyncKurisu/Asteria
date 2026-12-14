package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.broker.task.RecoveryScanner;
import dev.asteria.common.json.Json;
import dev.asteria.server.BrokerApplication;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskEvent;
import dev.asteria.storage.TaskTransitionResult;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Test-only process with a loopback control channel inside the actual Broker session. */
public final class BrokerProcess {
    private final JdbcTaskStore store;
    private final TaskAttemptRepository attempts;
    private final RecoveryScanner recovery;
    private final dev.asteria.broker.task.TaskService tasks;
    private final dev.asteria.broker.worker.WorkerRegistry workers;
    private final Map<String, TaskEvent> events = new ConcurrentHashMap<>();

    private BrokerProcess(ConfigurableApplicationContext context) {
        store = context.getBean(JdbcTaskStore.class);
        attempts = new TaskAttemptRepository(context.getBean(javax.sql.DataSource.class));
        recovery = context.getBean(RecoveryScanner.class);
        tasks = context.getBean(dev.asteria.broker.task.TaskService.class);
        workers = context.getBean(dev.asteria.broker.worker.WorkerRegistry.class);
    }

    public static void main(String[] args) throws Exception {
        int controlPort = Integer.parseInt(args[0]);
        System.setProperty("spring.datasource.hikari.data-source-properties.connectionAttributes",
                "asteriaPid:" + ProcessHandle.current().pid());
        ConfigurableApplicationContext context = SpringApplication.run(BrokerApplication.class,
                Arrays.copyOfRange(args, 1, args.length));
        BrokerProcess broker = new BrokerProcess(context);
        try (ServerSocket server = new ServerSocket(controlPort, 16, InetAddress.getByName("127.0.0.1"))) {
            while (context.isActive()) {
                try (Socket socket = server.accept();
                     BufferedReader input = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                     PrintWriter output = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8)) {
                    try {
                        output.println(Json.write(broker.execute(Json.read(input.readLine(), JsonNode.class))));
                    } catch (Exception failure) {
                        output.println(Json.write(Map.of("error", failure.toString())));
                    }
                }
            }
        } finally {
            context.close();
        }
    }

    private Object execute(JsonNode request) throws Exception {
        String command = request.path("command").asText();
        if ("jvm-sample".equals(command)) {
            var sample = JvmTestTelemetry.sample();
            sample.put("pendingDispatches", tasks.pendingDispatches());
            return sample;
        }
        if ("activity".equals(command)) {
            var connection = workers.boundConnection(request.path("workerId").asText());
            return Map.of("idle", tasks.activity().isIdle(request.path("bucketId").asInt()),
                    "pendingRpc", connection.map(dev.asteria.remote.Connection::pendingCount).orElse(0),
                    "connectionOpen", connection.map(dev.asteria.remote.Connection::isOpen).orElse(false));
        }
        if ("stop-recovery".equals(command)) {
            recovery.close();
            return Map.of("stopped", true);
        }
        if ("scope".equals(command)) {
            return Map.of("current", store.runForTask(request.path("taskId").asText()).getScope() != null);
        }
        if ("capture-ack".equals(command) || "capture-expiry".equals(command)) {
            String taskId = request.path("taskId").asText();
            RunData run = store.runForTask(taskId);
            TaskData task = run.getJobs().stream().flatMap(job -> job.getTasks().stream())
                    .filter(candidate -> candidate.getId().equals(taskId)).findFirst().orElseThrow();
            TaskEvent event;
            if ("capture-expiry".equals(command)) {
                TaskAttempt attempt = attempts.find(taskId, task.getCurrentAttemptNo()).orElseThrow();
                event = TaskEvent.leaseExpired(task, attempt, Instant.now());
            } else {
                event = TaskEvent.local(TaskEvent.Type.DISPATCH_ACK, task, task.getWorkerId(), Instant.now(), null);
            }
            String key = UUID.randomUUID().toString();
            events.put(key, event.withScope(store.admissionScope(run.getBucketId())));
            return Map.of("key", key);
        }
        if ("apply-scope".equals(command)) {
            RunData run = store.runForTask(request.path("taskId").asText());
            TaskData task = run.getJobs().stream().flatMap(job -> job.getTasks().stream())
                    .filter(candidate -> candidate.getId().equals(request.path("taskId").asText()))
                    .findFirst().orElseThrow();
            var scope = new dev.asteria.storage.BucketWriteScope(run.getBucketId(),
                    request.path("brokerId").asText(), request.path("instanceId").asText(),
                    request.path("epoch").asLong());
            return result(store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DISPATCH_ACK,
                    task, task.getWorkerId(), Instant.now(), null).withScope(scope)));
        }
        TaskEvent event = events.get(request.path("key").asText());
        if (event == null) {
            throw new IllegalArgumentException("Unknown captured event");
        }
        if ("apply".equals(command)) {
            return result(store.applyTaskEvent(event));
        }
        if ("race".equals(command)) {
            CountDownLatch start = new CountDownLatch(1);
            var pool = Executors.newFixedThreadPool(2);
            try {
                var first = pool.submit(() -> { start.await(); return store.applyTaskEvent(event); });
                var second = pool.submit(() -> { start.await(); return store.applyTaskEvent(event); });
                start.countDown();
                return Map.of("first", result(first.get(10, TimeUnit.SECONDS)),
                        "second", result(second.get(10, TimeUnit.SECONDS)));
            } finally {
                pool.shutdownNow();
            }
        }
        throw new IllegalArgumentException("Unknown command");
    }

    private Map<String, Object> result(TaskTransitionResult result) {
        return Map.of("disposition", result.getDisposition().name(),
                "rejectionCode", result.getRejectionCode() == null ? "" : result.getRejectionCode());
    }
}
