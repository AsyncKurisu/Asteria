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
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/** Broker-local connection registry. Heartbeat timestamps from clients are not used for liveness. */
public final class WorkerRegistry implements RpcHandler, AutoCloseable {
    private final String brokerId;
    private final RegistrationStore store;
    private final Clock clock;
    private final Duration timeout;
    private final LongSupplier monotonicTime;
    private final Map<String, Entry> workers = new HashMap<>();
    private final Map<Connection, String> bindings = new IdentityHashMap<>();
    private final ScheduledThreadPoolExecutor checker;
    private boolean closed;

    public WorkerRegistry(String brokerId, RegistrationStore store, Clock clock,
                          Duration timeout, Duration checkInterval) {
        this(brokerId, store, clock, timeout, checkInterval, System::nanoTime);
    }

    WorkerRegistry(String brokerId, RegistrationStore store, Clock clock,
                   Duration timeout, Duration checkInterval, LongSupplier monotonicTime) {
        if (brokerId == null || brokerId.isBlank() || brokerId.length() > 128
                || timeout.toMillis() < 1 || checkInterval.toMillis() < 1) {
            throw new IllegalArgumentException("Broker ID and positive heartbeat intervals are required");
        }
        this.brokerId = brokerId;
        this.store = Objects.requireNonNull(store);
        this.clock = Objects.requireNonNull(clock);
        this.timeout = timeout;
        this.monotonicTime = Objects.requireNonNull(monotonicTime);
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
            return CompletableFuture.completedFuture(register(connection, (Register) request.getPayload(),
                    request.getRequestId()));
        }
        if (request.getType() == MessageType.HEARTBEAT) {
            return CompletableFuture.completedFuture(heartbeat(connection, (Heartbeat) request.getPayload(),
                    request.getRequestId()));
        }
        return CompletableFuture.failedFuture(new IllegalArgumentException("Unsupported registration request"));
    }

    private RegisterAck register(Connection connection, Register request, long requestId) {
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
            boolean sameConnection = previous != null && previous.connection == connection;
            long capacityWatermark = sameConnection ? Math.max(requestId, previous.capacityRequestId) : requestId;
            Entry entry = new Entry(connection, registration, appId, now, capacityWatermark);
            if (sameConnection) {
                entry.metricsSequence = previous.metricsSequence;
                entry.capacityRejectedAtNanos = previous.capacityRejectedAtNanos;
                entry.capacitySuppressionNanos = previous.capacitySuppressionNanos;
            }
            workers.put(request.getWorkerId(), entry);
            return new RegisterAck(true, null, appId, brokerId);
        } catch (IllegalArgumentException invalid) {
            return new RegisterAck(false, invalid.getMessage(), null, null);
        }
    }

    private HeartbeatAck heartbeat(Connection connection, Heartbeat request, long requestId) {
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
        long receivedAtNanos = metricsTimeNanos();
        // RPC business threads can observe requests out of order on the same open connection.
        boolean newerCapacity = requestId > entry.capacityRequestId;
        store.heartbeat(brokerId, request.getWorkerId(), newerCapacity ? request.getActiveCount() : entry.active,
                newerCapacity ? request.getQueuedCount() : entry.queued,
                newerCapacity ? request.getAvailableQueueSlots() : entry.available, now);
        entry.offlinePersisted = false;
        entry.receivedAt = now;
        if (newerCapacity) {
            entry.adaptiveLoad.heartbeat();
            entry.capacityRequestId = requestId;
            entry.capacityReceivedAtNanos = receivedAtNanos;
            if (entry.capacityRejectedAtNanos != null
                    && receivedAtNanos - entry.capacityRejectedAtNanos >= entry.capacitySuppressionNanos) {
                entry.capacityRejectedAtNanos = null;
            }
            entry.active = request.getActiveCount();
            entry.queued = request.getQueuedCount();
            entry.available = request.getAvailableQueueSlots();
            var metrics = request.getMetrics();
            long sequence = WorkerMetrics.sequenceOf(metrics);
            if (sequence == 0 || sequence > entry.metricsSequence) {
                entry.metrics = WorkerMetrics.parse(metrics, receivedAtNanos);
                if (entry.metrics != null) {
                    entry.metricsSequence = sequence;
                }
            }
        }
        return new HeartbeatAck(true, null);
    }

    /** Reads the same monotonic scale used when accepting a metrics snapshot. */
    public long metricsTimeNanos() {
        return monotonicTime.getAsLong();
    }

    private boolean live(Entry entry) {
        return entry.connection.isOpen() && clock.instant().isBefore(entry.receivedAt.plus(timeout));
    }

    /** Excludes closed/expired connections immediately, even before the catalog check has run. */
    public synchronized List<RegisteredWorker> onlineWorkers() {
        return workers.values().stream().filter(this::live)
                .map(entry -> entry.snapshot(true)).toList();
    }

    /** Captures local registration, liveness and capacity without exposing mutable entries. */
    public synchronized List<RegisteredWorker> workersSnapshot() {
        return workers.values().stream()
                .map(entry -> entry.snapshot(!closed && live(entry))).toList();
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

    /** Requires the same registration generation that produced the routing snapshot. */
    public synchronized Optional<Connection> connectionFor(RegisteredWorker snapshot) {
        Entry entry = liveEntryFor(snapshot);
        return entry == null ? Optional.empty() : Optional.of(entry.connection);
    }

    /** Checks the latest snapshot of the same live registration before returning its connection. */
    public synchronized Optional<Connection> connectionFor(RegisteredWorker snapshot,
                                                            Predicate<RegisteredWorker> permitsDispatch) {
        Entry entry = liveEntryFor(snapshot);
        return entry != null && permitsDispatch.test(entry.snapshot(true))
                ? Optional.of(entry.connection) : Optional.empty();
    }

    private Entry liveEntryFor(RegisteredWorker snapshot) {
        WorkerRegistration registration = snapshot.getRegistration();
        Entry entry = workers.get(registration.getWorkerId());
        return !closed && entry != null && entry.registration == registration && live(entry) ? entry : null;
    }

    /** Returns the registered open connection even when its heartbeat has expired. */
    public synchronized Optional<Connection> boundConnection(String workerId) {
        Entry entry = workers.get(workerId);
        return !closed && entry != null && entry.connection.isOpen()
                ? Optional.of(entry.connection) : Optional.empty();
    }

    /** Captures the same registration generation as the report binding check. */
    public synchronized Optional<AdaptiveLoad> boundLoad(Connection connection, String workerId) {
        Entry entry = workers.get(workerId);
        return !closed && entry != null && entry.connection == connection && connection.isOpen()
                ? Optional.of(entry.adaptiveLoad) : Optional.empty();
    }

    /** Reports must come from the registered connection bound to the claimed Worker. */
    public boolean isBound(Connection connection, String workerId) {
        return boundLoad(connection, workerId).isPresent();
    }

    /** Suppresses capacity advice for a live binding until a newer heartbeat after the cooldown. */
    public synchronized boolean recordCapacityRejection(Connection connection, String workerId, long cooldownNanos) {
        if (cooldownNanos <= 0) {
            throw new IllegalArgumentException("Capacity rejection cooldown must be positive");
        }
        if (!isBound(connection, workerId)) {
            return false;
        }
        Entry current = workers.get(workerId);
        current.capacityRejectedAtNanos = metricsTimeNanos();
        current.capacitySuppressionNanos = cooldownNanos;
        return true;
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
        private final WorkerMetrics metrics;
        private final Long capacityReceivedAtNanos;
        private final boolean capacitySuppressed;
        private final AdaptiveLoad adaptiveLoad;

        public AdaptiveLoad adaptiveLoad() {
            return adaptiveLoad;
        }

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
            this(registration, applicationId, receivedAt, activeCount, queuedCount, availableQueueSlots, online, null);
        }

        public RegisteredWorker(WorkerRegistration registration, String applicationId, Instant receivedAt,
                                int activeCount, int queuedCount, int availableQueueSlots, boolean online,
                                WorkerMetrics metrics) {
            this(registration, applicationId, receivedAt, activeCount, queuedCount, availableQueueSlots, online,
                    metrics, null, false, new AdaptiveLoad());
        }

        private RegisteredWorker(WorkerRegistration registration, String applicationId, Instant receivedAt,
                                 int activeCount, int queuedCount, int availableQueueSlots, boolean online,
                                 WorkerMetrics metrics, Long capacityReceivedAtNanos, boolean capacitySuppressed,
                                 AdaptiveLoad adaptiveLoad) {
            this.adaptiveLoad = adaptiveLoad;
            this.registration = registration;
            this.applicationId = applicationId;
            this.receivedAt = receivedAt;
            this.activeCount = activeCount;
            this.queuedCount = queuedCount;
            this.availableQueueSlots = availableQueueSlots;
            this.online = online;
            this.metrics = online ? metrics : null;
            this.capacityReceivedAtNanos = online ? capacityReceivedAtNanos : null;
            this.capacitySuppressed = capacitySuppressed;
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

        public boolean isCapacitySuppressed() {
            return capacitySuppressed;
        }

        /** Returns the captured sample. The selector checks its age when scoring. */
        public WorkerMetrics getMetrics() {
            return metrics;
        }

        /** Checks the last accepted base heartbeat using the registry's monotonic clock. */
        public boolean hasFreshCapacity(long nowNanos, long maxAgeNanos) {
            if (capacityReceivedAtNanos == null) {
                return false;
            }
            long age = nowNanos - capacityReceivedAtNanos;
            return age >= 0 && age < maxAgeNanos;
        }
    }

    private static final class Entry {
        private final Connection connection;
        private final WorkerRegistration registration;
        private final String appId;
        private final AdaptiveLoad adaptiveLoad = new AdaptiveLoad();
        private long capacityRequestId;
        private Long capacityReceivedAtNanos;
        private Long capacityRejectedAtNanos;
        private long capacitySuppressionNanos;
        private Instant receivedAt;
        private boolean offlinePersisted;
        private int active;
        private int queued;
        private int available;
        private long metricsSequence;
        private WorkerMetrics metrics;

        private Entry(Connection connection, WorkerRegistration registration, String appId, Instant receivedAt,
                      long capacityRequestId) {
            this.connection = connection;
            this.registration = registration;
            this.appId = appId;
            this.receivedAt = receivedAt;
            this.capacityRequestId = capacityRequestId;
            available = registration.getQueueCapacity();
        }

        private RegisteredWorker snapshot(boolean online) {
            return new RegisteredWorker(registration, appId, receivedAt, active, queued, available, online, metrics,
                    capacityReceivedAtNanos, capacityRejectedAtNanos != null, adaptiveLoad);
        }
    }
}
