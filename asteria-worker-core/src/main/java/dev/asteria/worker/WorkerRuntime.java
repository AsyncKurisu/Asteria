package dev.asteria.worker;

import dev.asteria.common.thread.NamedThreads;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.protocol.payload.DispatchAck;
import dev.asteria.protocol.payload.DispatchTask;
import dev.asteria.protocol.payload.CancelResult;
import dev.asteria.protocol.payload.CancelStatus;
import dev.asteria.protocol.payload.CancelTask;
import dev.asteria.protocol.payload.Payload;
import dev.asteria.protocol.payload.Heartbeat;
import dev.asteria.protocol.payload.HeartbeatAck;
import dev.asteria.protocol.payload.Register;
import dev.asteria.protocol.payload.RegisterAck;
import dev.asteria.remote.Connection;
import dev.asteria.remote.RpcClient;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/** Registers independently with every configured Broker and owns all Worker resources. */
public final class WorkerRuntime implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(WorkerRuntime.class.getName());
    private static final long CAPACITY_LOG_INTERVAL_SECONDS = 30;
    private final WorkerContext context;
    private final Register registration;
    private final List<BrokerSession> sessions = new ArrayList<>();
    private final ScheduledThreadPoolExecutor timer;
    private final long heartbeatMillis;
    private final Duration requestTimeout;
    private final TaskRunner taskRunner;
    private volatile boolean closed;
    private boolean started;

    public WorkerRuntime(String workerId, String applicationName, String host, int port,
                         Map<String, Set<String>> tags, WorkerContext context,
                         List<InetSocketAddress> brokers, Duration heartbeatInterval,
                         Duration reconnectInterval, Duration requestTimeout) {
        this(workerId, applicationName, host, port, tags, context, brokers, heartbeatInterval,
                reconnectInterval, requestTimeout, 5, Duration.ofSeconds(1));
    }

    public WorkerRuntime(String workerId, String applicationName, String host, int port,
                         Map<String, Set<String>> tags, WorkerContext context,
                         List<InetSocketAddress> brokers, Duration heartbeatInterval,
                         Duration reconnectInterval, Duration requestTimeout,
                         int reportMaxAttempts, Duration reportRetryInterval) {
        this(workerId, applicationName, host, port, tags, context, brokers, heartbeatInterval,
                reconnectInterval, requestTimeout, reportMaxAttempts, reportRetryInterval, 1.0 / 3.0);
    }

    /** Configures per-Attempt renewal independently of node heartbeats and result reports. */
    public WorkerRuntime(String workerId, String applicationName, String host, int port,
                         Map<String, Set<String>> tags, WorkerContext context,
                         List<InetSocketAddress> brokers, Duration heartbeatInterval,
                         Duration reconnectInterval, Duration requestTimeout,
                         int reportMaxAttempts, Duration reportRetryInterval, double leaseRenewRatio) {
        this.context = Objects.requireNonNull(context);
        registration = new Register(workerId, applicationName, host, port, context.getExecutors().names(),
                tags, context.getMaxConcurrency(), context.getQueueCapacity());
        heartbeatMillis = positiveMillis(heartbeatInterval);
        positiveMillis(reconnectInterval);
        positiveMillis(requestTimeout);
        this.requestTimeout = requestTimeout;
        taskRunner = new TaskRunner(context, workerId, requestTimeout, reportMaxAttempts,
                reportRetryInterval, leaseRenewRatio);
        if (brokers == null || brokers.isEmpty() || brokers.stream().anyMatch(Objects::isNull)
                || brokers.stream().distinct().count() != brokers.size()) {
            throw new IllegalArgumentException("Distinct Broker addresses are required");
        }
        timer = new ScheduledThreadPoolExecutor(1, new NamedThreads("worker-heartbeat"));
        timer.setRemoveOnCancelPolicy(true);
        try {
            for (InetSocketAddress address : brokers) {
                sessions.add(new BrokerSession(address, reconnectInterval));
            }
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    private static long positiveMillis(Duration duration) {
        long millis = Objects.requireNonNull(duration).toMillis();
        if (millis < 1) {
            throw new IllegalArgumentException("Intervals must be at least one millisecond");
        }
        return millis;
    }

    /** Starts connections asynchronously; an unavailable Broker does not block other Brokers. */
    public synchronized void start() {
        if (started || closed) {
            throw new IllegalStateException("Worker already started or closed");
        }
        started = true;
        try {
            sessions.forEach(session -> session.client.start());
            timer.scheduleWithFixedDelay(() -> sessions.forEach(BrokerSession::pulse),
                    0, heartbeatMillis, TimeUnit.MILLISECONDS);
            timer.scheduleWithFixedDelay(this::logCapacityRejections, CAPACITY_LOG_INTERVAL_SECONDS,
                    CAPACITY_LOG_INTERVAL_SECONDS, TimeUnit.SECONDS);
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    public int registeredBrokerCount() {
        return (int) sessions.stream().filter(BrokerSession::registered).count();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        timer.shutdownNow();
        taskRunner.close();
        sessions.forEach(session -> session.client.close());
        context.close();
        logCapacityRejections();
    }

    private void logCapacityRejections() {
        LOG.log(System.Logger.Level.INFO, "role=worker worker_id={0} worker_capacity_rejection={1}",
                registration.getWorkerId(), Long.toString(context.capacityRejectionCount()));
    }

    private final class BrokerSession {
        private final RpcClient client;
        private Connection connection;
        private boolean active;
        private boolean pending;
        private long metricsSequence;

        private BrokerSession(InetSocketAddress address, Duration reconnectInterval) {
            client = new RpcClient(address, this::handle, reconnectInterval);
        }

        private synchronized CompletableFuture<Payload> handle(
                Connection origin, ProtocolMessage request) {
            if (!registered() || origin != connection) {
                if (request.getType() == MessageType.DISPATCH_TASK) {
                    return CompletableFuture.completedFuture(new DispatchAck(((DispatchTask) request.getPayload()).getTaskId(),
                            ((DispatchTask) request.getPayload()).getExecutionId(),
                            ((DispatchTask) request.getPayload()).getAttemptNo(),
                            ((DispatchTask) request.getPayload()).getFencingToken(), false, "Broker connection is not registered"));
                }
                return CompletableFuture.completedFuture(new CancelResult(((CancelTask) request.getPayload()).getTaskId(),
                        ((CancelTask) request.getPayload()).getExecutionId(),
                        ((CancelTask) request.getPayload()).getAttemptNo(),
                        ((CancelTask) request.getPayload()).getFencingToken(), CancelStatus.REJECTED,
                        "Broker connection is not registered"));
            }
            if (request.getType() == MessageType.DISPATCH_TASK) {
                return CompletableFuture.completedFuture(taskRunner.dispatch(origin,
                        (DispatchTask) request.getPayload()));
            }
            if (request.getType() == MessageType.CANCEL_TASK) {
                return CompletableFuture.completedFuture(taskRunner.cancel(origin, (CancelTask) request.getPayload()));
            }
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unsupported Worker request"));
        }

        private synchronized boolean registered() {
            return !closed && active && connection != null && connection.isOpen();
        }

        private synchronized void pulse() {
            if (closed) {
                return;
            }
            Connection current = client.connection().orElse(null);
            if (current != connection) {
                connection = current;
                active = false;
                pending = false;
                metricsSequence = 0;
                if (current != null) {
                    current.whenClosed().thenRun(() -> {
                        try {
                            timer.execute(() -> taskRunner.abandonConnection(current));
                        } catch (RejectedExecutionException ignored) {
                            // Shutdown already interrupts the worker pool.
                        }
                    });
                }
            }
            if (current == null || pending) {
                return;
            }
            pending = true;
            boolean registering = !active;
            WorkerContext.Capacity capacity = context.capacity();
            try {
                current.request(registering ? MessageType.REGISTER : MessageType.HEARTBEAT,
                        registering ? registration : new Heartbeat(registration.getWorkerId(), capacity.getActiveCount(),
                                capacity.getQueuedCount(), capacity.getAvailableQueueSlots(), Instant.now(),
                                metricsSequence < Long.MAX_VALUE ? taskRunner.metricsSnapshot(++metricsSequence) : null),
                        requestTimeout)
                        .whenComplete((reply, error) -> complete(current, registering, reply, error));
            } catch (RuntimeException failure) {
                pending = false;
                if (registering) {
                    active = false;
                }
            }
        }

        private synchronized void complete(Connection origin, boolean registering,
                                           ProtocolMessage reply, Throwable error) {
            if (closed || connection != origin) {
                return;
            }
            pending = false;
            if (error == null && reply != null) {
                active = registering
                        ? ((RegisterAck) reply.getPayload()).isAccepted()
                        : ((HeartbeatAck) reply.getPayload()).isAccepted();
            } else if (registering) {
                active = false;
            }
        }
    }
}
