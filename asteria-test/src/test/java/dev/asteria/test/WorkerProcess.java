package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.payload.ReportAck;
import dev.asteria.protocol.payload.TaskSuccess;
import dev.asteria.protocol.payload.DispatchTask;
import dev.asteria.remote.Connection;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.TaskContext;
import dev.asteria.worker.TaskExecutor;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Test-only child process. Its loopback control socket is never part of a Broker or Worker API. */
public final class WorkerProcess {
    private final String id;
    private final dev.asteria.common.metrics.Telemetry telemetry;
    private final WorkerContext context;
    private final WorkerRuntime runtime;
    private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
    private final Map<String, CountDownLatch> gates = new ConcurrentHashMap<>();
    private final Map<String, JsonNode> completed = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, JsonNode>> observedContexts = new ConcurrentHashMap<>();
    private final Set<String> interruptedTasks = ConcurrentHashMap.newKeySet();

    private WorkerProcess(String id, List<Integer> rpcPorts, long heartbeatMillis, long requestTimeoutMillis,
                          int maxConcurrency) {
        this.id = id;
        Map<String, TaskExecutor> executors = new HashMap<>();
        executors.put("execute", this::execute);
        if (id.equals("worker-A")) {
            executors.put("only-A", this::execute);
        }
        telemetry = dev.asteria.common.metrics.Telemetry.open(false, id, System::getProperty);
        context = new WorkerContext(new ExecutorRegistry(executors), maxConcurrency, 1, telemetry);
        runtime = new WorkerRuntime(id, "phase1-e2e", "127.0.0.1", 0,
                Map.of("region", Set.of(id.equals("worker-A") ? "east" : "west")), context,
                rpcPorts.stream().map(port -> new InetSocketAddress("127.0.0.1", port)).toList(),
                Duration.ofMillis(heartbeatMillis), Duration.ofMillis(200), Duration.ofMillis(requestTimeoutMillis),
                5, Duration.ofMillis(100));
    }

    private void execute(TaskContext task) throws Exception {
        JsonNode parameters = task.getParameters();
        if (Boolean.getBoolean("asteria.test.observation") && parameters.path("diagnostic").asBoolean()) {
            int wait = parameters.path("durationMillis").asInt();
            if (wait > 0) {
                Thread.sleep(wait);
            }
            return;
        }
        DispatchTask received = receivedDispatch(task);
        // Test-only evidence also exists when the current business call is still blocked.
        observedContexts.computeIfAbsent(task.getTaskId(), ignored -> new ConcurrentHashMap<>())
                .put(task.getAttemptNo(), Json.tree(Map.of(
                "taskId", task.getTaskId(), "jobId", task.getJobId(),
                "executionId", task.getExecutionId(), "attemptNo", task.getAttemptNo(),
                "fencingToken", received.getFencingToken())));
        int call = calls.computeIfAbsent(task.getTaskId(), ignored -> new AtomicInteger()).incrementAndGet();
        long started = System.currentTimeMillis();
        if (parameters.path("fail").asBoolean()
                || id.equals(parameters.path("failWorker").asText())
                || call <= parameters.path("failFirst").asInt()) {
            throw new IllegalStateException("expected execution failure on " + id + ", call " + call);
        }
        String gate = parameters.path("gate").asText();
        boolean gatedAttempt = !parameters.has("gateAttempt") || parameters.path("gateAttempt").asInt() == task.getAttemptNo();
        boolean gatedWorker = !parameters.has("gateWorker") || id.equals(parameters.path("gateWorker").asText());
        if (!gate.isEmpty() && gatedAttempt && gatedWorker) {
            if (parameters.path("gateByAttempt").asBoolean()) {
                gate += ":" + task.getAttemptNo();
            }
            final String gateName = gate;
            boolean stopped = false;
            while (!stopped) {
                try {
                    stopped = gates.computeIfAbsent(gateName, ignored -> new CountDownLatch(1))
                            .await(45, TimeUnit.SECONDS);
                    if (!stopped) {
                        throw new IllegalStateException("Test gate deadline exceeded: " + gate);
                    }
                } catch (InterruptedException interrupted) {
                    if (!parameters.path("ignoreInterrupt").asBoolean()) {
                        interruptedTasks.add(task.getTaskId());
                        throw interrupted;
                    }
                }
            }
        }
        long delay = Math.addExact(parameters.path("durationMillis").asLong(),
                parameters.path("workerExtraDelayMillis").path(id).asLong());
        if (delay > 0) {
            Thread.sleep(delay);
        }
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("workerId", id);
        values.put("pid", ProcessHandle.current().pid());
        values.put("taskId", task.getTaskId());
        values.put("jobId", task.getJobId());
        values.put("executionId", task.getExecutionId());
        values.put("attemptNo", task.getAttemptNo());
        values.put("runId", task.getRunId());
        values.put("fencingToken", received.getFencingToken());
        values.put("leaseDurationMillis", received.getLeaseDurationMillis());
        values.put("leaseExpireAt", received.getLeaseExpireAt().toString());
        values.put("call", call);
        values.put("startedAt", started);
        values.put("finishedAt", System.currentTimeMillis());
        values.put("input", parameters);
        JsonNode result = Json.tree(values);
        completed.put(task.getTaskId(), result);
        task.setResult(result);
    }

    /** Inspects transport metadata without adding a production Handler API just for the E2E. */
    private DispatchTask receivedDispatch(TaskContext task) throws ReflectiveOperationException {
        Field runnerField = WorkerRuntime.class.getDeclaredField("taskRunner");
        runnerField.setAccessible(true);
        Object runner = runnerField.get(runtime);
        Field executionsField = runner.getClass().getDeclaredField("executions");
        executionsField.setAccessible(true);
        Map<?, ?> executions = (Map<?, ?>) executionsField.get(runner);
        Object execution = executions.get(task.getExecutionId() + ":" + task.getAttemptNo());
        if (execution == null) {
            throw new IllegalStateException("No current local execution for the Handler");
        }
        Field dispatchField = execution.getClass().getDeclaredField("task");
        dispatchField.setAccessible(true);
        return (DispatchTask) dispatchField.get(execution);
    }

    private List<Connection> connections() throws Exception {
        Field sessionsField = WorkerRuntime.class.getDeclaredField("sessions");
        sessionsField.setAccessible(true);
        List<?> sessions = (List<?>) sessionsField.get(runtime);
        List<Connection> connections = new ArrayList<>();
        for (Object session : sessions) {
            Field connectionField = session.getClass().getDeclaredField("connection");
            connectionField.setAccessible(true);
            synchronized (session) {
                Connection connection = (Connection) connectionField.get(session);
                if (connection != null && connection.isOpen()) {
                    connections.add(connection);
                }
            }
        }
        return connections;
    }

    private List<Map<String, Object>> sessionStatus() throws Exception {
        Field sessionsField = WorkerRuntime.class.getDeclaredField("sessions");
        sessionsField.setAccessible(true);
        List<Map<String, Object>> statuses = new ArrayList<>();
        for (Object session : (List<?>) sessionsField.get(runtime)) {
            Field connectionField = session.getClass().getDeclaredField("connection");
            Field clientField = session.getClass().getDeclaredField("client");
            Field activeField = session.getClass().getDeclaredField("active");
            Field pendingField = session.getClass().getDeclaredField("pending");
            for (Field field : List.of(connectionField, clientField, activeField, pendingField)) {
                field.setAccessible(true);
            }
            Object client = clientField.get(session);
            Field addressField = client.getClass().getDeclaredField("address");
            addressField.setAccessible(true);
            InetSocketAddress address = (InetSocketAddress) addressField.get(client);
            synchronized (session) {
                Connection connection = (Connection) connectionField.get(session);
                statuses.add(Map.of("configuredPort", address.getPort(),
                        "cachedConnection", connection == null ? 0 : System.identityHashCode(connection),
                        "remote", connection == null ? "" : connection.remoteAddress().toString(),
                        "open", connection != null && connection.isOpen(),
                        "active", activeField.getBoolean(session), "pending", pendingField.getBoolean(session)));
            }
        }
        return statuses;
    }

    private Object command(JsonNode command) throws Exception {
        switch (command.path("command").asText()) {
            case "jvm-sample": {
                var sample = JvmTestTelemetry.sample();
                var capacity = context.capacity();
                sample.put("activeCount", capacity.getActiveCount());
                sample.put("queuedCount", capacity.getQueuedCount());
                return sample;
            }
            case "status":
                Map<String, Integer> counts = new HashMap<>();
                calls.forEach((task, count) -> counts.put(task, count.get()));
                return Map.of("workerId", id, "pid", ProcessHandle.current().pid(),
                        "registered", runtime.registeredBrokerCount(), "calls", counts,
                        "active", context.capacity().getActiveCount(), "queued", context.capacity().getQueuedCount(),
                        "interruptedTasks", interruptedTasks,
                        "connections", connections().stream().map(System::identityHashCode).toList(),
                        "sessions", sessionStatus());
            case "release":
                gates.computeIfAbsent(command.path("gate").asText(), ignored -> new CountDownLatch(1)).countDown();
                return Map.of("released", true);
            case "disconnect":
                List<Integer> old = connections().stream().map(System::identityHashCode).toList();
                for (Connection connection : connections()) {
                    connection.close();
                }
                return Map.of("previousConnections", old);
            case "heartbeat":
                WorkerContext.Capacity capacity = context.capacity();
                for (Connection connection : connections()) {
                    var ack = (dev.asteria.protocol.payload.HeartbeatAck) connection.request(MessageType.HEARTBEAT,
                            new dev.asteria.protocol.payload.Heartbeat(id, capacity.getActiveCount(),
                                    capacity.getQueuedCount(), capacity.getAvailableQueueSlots(), Instant.now()),
                            Duration.ofSeconds(3)).get(5, TimeUnit.SECONDS).getPayload();
                    if (!ack.isAccepted()) {
                        throw new IllegalStateException("Heartbeat restoration rejected: " + ack.getMessage());
                    }
                }
                return Map.of("heartbeat", true);
            case "duplicate":
            case "stale-success":
                String task = command.path("taskId").asText();
                JsonNode result = completed.get(task);
                if (command.path("command").asText().equals("stale-success")) {
                    result = observedContexts.getOrDefault(task, Map.of()).get(command.path("attemptNo").asInt());
                }
                if (result == null) {
                    throw new IllegalArgumentException("Task did not complete in this process: " + task);
                }
                int rpcPort = command.path("rpcPort").asInt();
                Connection origin = connections().stream().filter(connection ->
                        ((InetSocketAddress) connection.remoteAddress()).getPort() == rpcPort).findFirst().orElseThrow();
                int reportedAttempt = command.path("command").asText().equals("stale-success")
                        ? command.path("attemptNo").asInt() : result.path("attemptNo").asInt();
                ReportAck ack = (ReportAck) origin.request(MessageType.TASK_SUCCESS,
                        new TaskSuccess(result.path("jobId").asText(), task, result.path("executionId").asText(),
                                reportedAttempt, result.path("fencingToken").asText(), id, Instant.now(), result),
                        Duration.ofSeconds(3)).get(5, TimeUnit.SECONDS).getPayload();
                return Map.of("accepted", ack.isAccepted(), "disposition", ack.getDisposition().name(),
                        "rejectionCode", ack.getRejectionCode() == null ? "" : ack.getRejectionCode());
            case "fenced-report":
                JsonNode observed = observedContexts.getOrDefault(command.path("taskId").asText(), Map.of())
                        .get(command.path("attemptNo").asInt());
                if (observed == null) {
                    throw new IllegalArgumentException("No observed Handler Attempt for fenced test report");
                }
                Connection reportOrigin = connections().stream().filter(connection ->
                        ((InetSocketAddress) connection.remoteAddress()).getPort() == command.path("rpcPort").asInt())
                        .findFirst().orElseThrow();
                String token = command.path("fencingToken").asText();
                String jobId = observed.path("jobId").asText();
                String taskId = observed.path("taskId").asText();
                String executionId = observed.path("executionId").asText();
                int attemptNo = observed.path("attemptNo").asInt();
                MessageType type = MessageType.valueOf(command.path("type").asText());
                dev.asteria.protocol.payload.Payload report = switch (type) {
                    case TASK_STARTED -> new dev.asteria.protocol.payload.TaskStarted(jobId, taskId, executionId,
                            attemptNo, token, id, Instant.now());
                    case TASK_SUCCESS -> new TaskSuccess(jobId, taskId, executionId, attemptNo, token, id,
                            Instant.now(), Json.tree(Map.of("late", true)));
                    case TASK_FAILED -> new dev.asteria.protocol.payload.TaskFailed(jobId, taskId, executionId,
                            attemptNo, token, id, Instant.now(), "fenced test failure", null, true);
                    case TASK_STOPPED -> new dev.asteria.protocol.payload.TaskStopped(jobId, taskId, executionId,
                            attemptNo, token, id, Instant.now(), dev.asteria.protocol.payload.CancelReason.TIMEOUT);
                    default -> throw new IllegalArgumentException("Unsupported fenced test report");
                };
                return reportOrigin.request(type, report, Duration.ofSeconds(3)).get(5, TimeUnit.SECONDS).getPayload();
            case "renew":
                Connection renewalOrigin = connections().stream().filter(connection ->
                        ((InetSocketAddress) connection.remoteAddress()).getPort() == command.path("rpcPort").asInt())
                        .findFirst().orElseThrow();
                var renewal = new dev.asteria.protocol.payload.LeaseRenew(command.path("jobId").asText(),
                        command.path("taskId").asText(), id, command.path("executionId").asText(),
                        command.path("attemptNo").asInt(), command.path("fencingToken").asText(),
                        command.path("renewSeq").asLong());
                return renewalOrigin.request(MessageType.LEASE_RENEW, renewal, Duration.ofSeconds(3))
                        .get(5, TimeUnit.SECONDS).getPayload();
            default:
                throw new IllegalArgumentException("Unknown test command");
        }
    }

    public static void main(String[] args) throws Exception {
        boolean brokerList = args[1].startsWith("brokers=");
        int controlIndex = brokerList ? 2 : 3;
        long heartbeatMillis = args.length > controlIndex + 1 ? Long.parseLong(args[controlIndex + 1]) : 100;
        long requestTimeoutMillis = args.length > controlIndex + 2 ? Long.parseLong(args[controlIndex + 2]) : 3000;
        int maxConcurrency = args.length > controlIndex + 3 ? Integer.parseInt(args[controlIndex + 3]) : 1;
        List<Integer> ports = brokerList
                ? java.util.Arrays.stream(args[1].substring("brokers=".length()).split(","))
                        .map(Integer::parseInt).toList()
                : List.of(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
        WorkerProcess worker = new WorkerProcess(args[0], ports, heartbeatMillis, requestTimeoutMillis, maxConcurrency);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            worker.gates.values().forEach(CountDownLatch::countDown);
            worker.runtime.close();
            worker.telemetry.close();
        }, "e2e-worker-cleanup"));
        worker.runtime.start();
        try (ServerSocket server = new ServerSocket(Integer.parseInt(args[controlIndex]), 8, InetAddress.getLoopbackAddress())) {
            while (true) {
                try (Socket socket = server.accept();
                     BufferedReader input = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                     PrintWriter output = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8)) {
                    socket.setSoTimeout(5000);
                    try {
                        output.println(Json.write(worker.command(Json.read(input.readLine(), JsonNode.class))));
                    } catch (Exception failure) {
                        output.println(Json.write(Map.of("error", failure.toString())));
                    }
                }
            }
        }
    }
}
