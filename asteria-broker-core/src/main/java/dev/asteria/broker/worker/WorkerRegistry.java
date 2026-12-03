package dev.asteria.broker.worker;

import dev.asteria.common.thread.NamedThreads;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.protocol.payload.Heartbeat;
import dev.asteria.protocol.payload.HeartbeatAck;
import dev.asteria.protocol.payload.Payload;
import dev.asteria.protocol.payload.Register;
import dev.asteria.protocol.payload.RegisterAck;
import dev.asteria.remote.Connection;
import dev.asteria.remote.RpcHandler;
import dev.asteria.storage.RegistrationStore;
import dev.asteria.storage.WorkerRegistration;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Broker-local connection registry. Heartbeat timestamps from clients are not used for liveness. */
public final class WorkerRegistry implements RpcHandler, AutoCloseable {
    private final String brokerId;
    private final RegistrationStore store;
    private final Clock clock;
    private final Duration timeout;
    private final Map<String, Entry> workers = new HashMap<>();
    private final Map<Connection, String> bindings = new IdentityHashMap<>();
    private final ScheduledThreadPoolExecutor checker;
    private boolean closed;

    public WorkerRegistry(String brokerId, RegistrationStore store, Clock clock,
                          Duration timeout, Duration checkInterval) {
        if (brokerId == null || brokerId.isBlank() || brokerId.length() > 128
                || timeout.toMillis() < 1 || checkInterval.toMillis() < 1) {
            throw new IllegalArgumentException("Broker ID and positive heartbeat intervals are required");
        }
        this.brokerId = brokerId;
        this.store = Objects.requireNonNull(store);
        this.clock = Objects.requireNonNull(clock);
        this.timeout = timeout;
        store.offlineBroker(brokerId, clock.instant());
        checker = new ScheduledThreadPoolExecutor(1, new NamedThreads("worker-offline"));
        checker.scheduleWithFixedDelay(this::checkConnections,
                checkInterval.toMillis(), checkInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Called by RPC business threads, never by the Netty EventLoop. */
    @Override
    public synchronized CompletionStage<? extends Payload> handle(Connection connection, ProtocolMessage request) {
        if (closed || !connection.isOpen()) {
            return CompletableFuture.failedFuture(new IllegalStateException("Registry or connection closed"));
        }
        if (request.getType() == MessageType.REGISTER) {
            return CompletableFuture.completedFuture(register(connection, (Register) request.getPayload()));
        }
        if (request.getType() == MessageType.HEARTBEAT) {
            return CompletableFuture.completedFuture(heartbeat(connection, (Heartbeat) request.getPayload()));
        }
        return CompletableFuture.failedFuture(new IllegalArgumentException("Unsupported registration request"));
    }

    private RegisterAck register(Connection connection, Register request) {
        String bound = bindings.get(connection);
        if (bound != null && !bound.equals(request.getWorkerId())) {
            return new RegisterAck(false, "Connection already bound to another Worker", null, null);
        }
        Entry previous = workers.get(request.getWorkerId());
        if (previous != null && previous.connection != connection && previous.connection.isOpen()) {
            return new RegisterAck(false, "Worker ID already has an active connection", null, null);
        }
        WorkerRegistration registration = new WorkerRegistration(request.getWorkerId(), request.getAppName(),
                request.getHost(), request.getPort(), request.getExecutorNames(), request.getTags(),
                request.getMaxConcurrency(), request.getQueueCapacity());
        Instant now = clock.instant();
        try {
            String appId = store.register(brokerId, registration, now);
            bindings.put(connection, request.getWorkerId());
            workers.put(request.getWorkerId(), new Entry(connection, registration, appId, now));
            return new RegisterAck(true, null, appId, brokerId);
        } catch (IllegalArgumentException invalid) {
            return new RegisterAck(false, invalid.getMessage(), null, null);
        }
    }

    private HeartbeatAck heartbeat(Connection connection, Heartbeat request) {
        Entry entry = workers.get(request.getWorkerId());
        if (entry == null || entry.connection != connection || !connection.isOpen()) {
            return new HeartbeatAck(false, "Register on this connection before sending heartbeat");
        }
        int capacity = entry.registration.getQueueCapacity();
        if (request.getActiveCount() > entry.registration.getMaxConcurrency() || request.getQueuedCount() > capacity
                || request.getAvailableQueueSlots() != capacity - request.getQueuedCount()) {
            return new HeartbeatAck(false, "Capacity does not match registration");
        }
        Instant now = clock.instant();
        store.heartbeat(brokerId, request.getWorkerId(), request.getActiveCount(), request.getQueuedCount(),
                request.getAvailableQueueSlots(), now);
        entry.offlinePersisted = false;
        entry.receivedAt = now;
        entry.active = request.getActiveCount();
        entry.queued = request.getQueuedCount();
        entry.available = request.getAvailableQueueSlots();
        return new HeartbeatAck(true, null);
    }

    private boolean live(Entry entry) {
        return entry.connection.isOpen() && clock.instant().isBefore(entry.receivedAt.plus(timeout));
    }

    /** Excludes closed/expired connections immediately, even before the catalog check has run. */
    public synchronized List<RegisteredWorker> onlineWorkers() {
        return workers.values().stream().filter(this::live)
                .map(entry -> new RegisteredWorker(entry.registration, entry.appId, entry.receivedAt,
                        entry.active, entry.queued, entry.available)).toList();
    }

    /** Captures local registration, liveness and capacity without exposing mutable entries. */
    public synchronized List<RegisteredWorker> workersSnapshot() {
        return workers.values().stream()
                .map(entry -> new RegisteredWorker(entry.registration, entry.appId, entry.receivedAt,
                        entry.active, entry.queued, entry.available, !closed && live(entry))).toList();
    }

    /** Administrative availability is read from the shared catalog for each selection. */
    public Map<String, Boolean> enabledWorkers(List<String> ids) {
        return store.enabledWorkers(ids);
    }

    public void setEnabled(String workerId, boolean enabled) {
        store.setEnabled(workerId, enabled);
    }

    /** Returns only this Broker's current, live connection for dispatch. */
    public synchronized Optional<Connection> connection(String workerId) {
        Entry entry = workers.get(workerId);
        return entry != null && live(entry) ? Optional.of(entry.connection) : Optional.empty();
    }

    /** Returns the registered open connection even when its heartbeat has expired. */
    public synchronized Optional<Connection> boundConnection(String workerId) {
        Entry entry = workers.get(workerId);
        return !closed && entry != null && entry.connection.isOpen()
                ? Optional.of(entry.connection) : Optional.empty();
    }

    /** Reports must come from the registered connection bound to the claimed Worker. */
    public synchronized boolean isBound(Connection connection, String workerId) {
        Entry entry = workers.get(workerId);
        return !closed && entry != null && entry.connection == connection && connection.isOpen();
    }

    private synchronized void checkConnections() {
        if (closed) {
            return;
        }
        bindings.keySet().removeIf(connection -> !connection.isOpen());
        var iterator = workers.entrySet().iterator();
        while (iterator.hasNext()) {
            var item = iterator.next();
            Entry entry = item.getValue();
            if (!live(entry)) {
                try {
                    if (!entry.offlinePersisted) {
                        store.offline(brokerId, item.getKey(), clock.instant());
                        entry.offlinePersisted = true;
                    }
                    if (!entry.connection.isOpen()) {
                        iterator.remove();
                    }
                } catch (RuntimeException failure) {
                    System.getLogger(WorkerRegistry.class.getName()).log(System.Logger.Level.WARNING,
                            "Unable to persist Worker offline status; next check will retry", failure);
                }
            }
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        checker.shutdownNow();
        try {
            store.offlineBroker(brokerId, clock.instant());
        } finally {
            bindings.keySet().forEach(Connection::close);
            bindings.clear();
            workers.clear();
        }
    }

    public static final class RegisteredWorker {
        private final WorkerRegistration registration;
        private final String applicationId;
        private final Instant receivedAt;
        private final int activeCount;
        private final int queuedCount;
        private final int availableQueueSlots;
        private final boolean online;

        public RegisteredWorker(
                WorkerRegistration registration,
                String applicationId,
                Instant receivedAt,
                int activeCount,
                int queuedCount,
                int availableQueueSlots) {
            this(registration, applicationId, receivedAt, activeCount, queuedCount, availableQueueSlots, true);
        }

        public RegisteredWorker(
                WorkerRegistration registration,
                String applicationId,
                Instant receivedAt,
                int activeCount,
                int queuedCount,
                int availableQueueSlots,
                boolean online) {
            this.registration = registration;
            this.applicationId = applicationId;
            this.receivedAt = receivedAt;
            this.activeCount = activeCount;
            this.queuedCount = queuedCount;
            this.availableQueueSlots = availableQueueSlots;
            this.online = online;
        }

        public WorkerRegistration getRegistration() {
            return registration;
        }

        public String getApplicationId() {
            return applicationId;
        }

        public Instant getReceivedAt() {
            return receivedAt;
        }

        public int getActiveCount() {
            return activeCount;
        }

        public int getQueuedCount() {
            return queuedCount;
        }

        public int getAvailableQueueSlots() {
            return availableQueueSlots;
        }

        public boolean isOnline() {
            return online;
        }
    }

    private static final class Entry {
        private final Connection connection;
        private final WorkerRegistration registration;
        private final String appId;
        private Instant receivedAt;
        private boolean offlinePersisted;
        private int active;
        private int queued;
        private int available;

        private Entry(Connection connection, WorkerRegistration registration, String appId, Instant receivedAt) {
            this.connection = connection;
            this.registration = registration;
            this.appId = appId;
            this.receivedAt = receivedAt;
            available = registration.getQueueCapacity();
        }
    }
}
