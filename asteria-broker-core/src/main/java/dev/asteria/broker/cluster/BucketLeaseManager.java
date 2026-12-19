package dev.asteria.broker.cluster;

import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.BucketAuthorization;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.BucketOwnershipRepository;
import dev.asteria.storage.BucketOwnershipResult;
import dev.asteria.storage.BucketWriteScope;

import java.time.Duration;
import java.util.List;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/** Maintains this session's grants; new foreign grants require explicit committed failover confirmation. */
public final class BucketLeaseManager implements BucketAuthorization, AutoCloseable {
    interface Operations {
        List<BucketData> assignedBuckets();
        boolean sessionValid();
        BucketOwnershipResult acquire(BucketData expected);
        BucketOwnershipResult renew(BucketWriteScope scope);
        default Map<Integer, BucketOwnershipResult> renewActive(List<BucketWriteScope> scopes) {
            return Map.of();
        }
        BucketOwnershipResult activate(BucketWriteScope scope);
        void recover(BucketWriteScope scope);
        default boolean isSessionGrant(BucketData bucket) {
            return true;
        }
        default boolean isExplicitHandoff(BucketData bucket, BucketWriteScope fencedScope) {
            return false;
        }
    }

    private final Operations operations;
    private final long intervalNanos;
    private final int batchSize;
    private final LongSupplier nanoTime;
    private final Map<Integer, Grant> grants = new ConcurrentHashMap<>();
    private final Map<Integer, BucketWriteScope> fenced = new ConcurrentHashMap<>();
    private final Set<Integer> inFlight = ConcurrentHashMap.newKeySet();
    private final Map<Integer, Long> nextRecovery = new ConcurrentHashMap<>();
    private final ThreadLocal<BucketWriteScope> recoveryScope = new ThreadLocal<>();
    private final AtomicBoolean refreshing = new AtomicBoolean();
    private final AtomicBoolean recoveringAny = new AtomicBoolean();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(new NamedThreads("bucket-schedule"));
    private final ThreadPoolExecutor control = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(256), new NamedThreads("bucket-control"));
    private volatile boolean closed;
    private volatile boolean started;
    private volatile boolean sessionLost;
    private volatile Predicate<BucketWriteScope> recovery;
    private volatile long refreshDelayNanos;
    private int selectionCursor;

    public BucketLeaseManager(BucketOwnershipRepository repository, BrokerSession session,
                              Duration interval, int batchSize) {
        this(new Operations() {
            public List<BucketData> assignedBuckets() {
                return repository.assignedTo(session.getBrokerId());
            }
            public boolean sessionValid() {
                return session.isValid();
            }
            public BucketOwnershipResult acquire(BucketData bucket) {
                if (session.getInstanceId().equals(bucket.getOwnerInstanceId())) {
                    return repository.renew(bucket.getId(), session, bucket.getEpoch());
                }
                return repository.startupAcquire(bucket, session);
            }
            public BucketOwnershipResult renew(BucketWriteScope scope) {
                return repository.renew(scope.getBucketId(), session, scope.getEpoch());
            }
            public Map<Integer, BucketOwnershipResult> renewActive(List<BucketWriteScope> scopes) {
                return repository.renewActive(scopes, session);
            }
            public BucketOwnershipResult activate(BucketWriteScope scope) {
                return repository.activate(scope, session);
            }
            public void recover(BucketWriteScope scope) { }
            public boolean isSessionGrant(BucketData bucket) {
                return session.getBrokerId().equals(bucket.getOwnerBrokerId())
                        && session.getInstanceId().equals(bucket.getOwnerInstanceId());
            }
            public boolean isExplicitHandoff(BucketData bucket, BucketWriteScope old) {
                return "ACTIVE".equals(bucket.getState()) && bucket.getEpoch() > old.getEpoch()
                        && session.getBrokerId().equals(bucket.getOwnerBrokerId())
                        && session.getInstanceId().equals(bucket.getOwnerInstanceId());
            }
        }, interval, batchSize, System::nanoTime);
    }

    BucketLeaseManager(Operations operations, Duration interval, int batchSize, LongSupplier nanoTime) {
        this.operations = operations;
        this.intervalNanos = interval.toNanos();
        this.batchSize = batchSize;
        this.nanoTime = nanoTime;
        if (intervalNanos <= 0 || batchSize < 1) {
            throw new IllegalArgumentException("Positive interval and batch size required");
        }
        this.refreshDelayNanos = Math.max(1, Math.min(intervalNanos / batchSize, TimeUnit.SECONDS.toNanos(1)));
    }

    /** Starts asynchronous acquisition with a recovery operation that completes in one call. */
    public void start(Consumer<BucketWriteScope> recovery) {
        startRecovery(scope -> {
            recovery.accept(scope);
            return true;
        });
    }

    /** A false recovery result retains the grant and schedules another bounded recovery batch. */
    public synchronized void startRecovery(Predicate<BucketWriteScope> recovery) {
        if (closed || started) {
            throw new IllegalStateException("Bucket manager cannot be started");
        }
        this.recovery = java.util.Objects.requireNonNull(recovery, "recovery");
        started = true;
        scheduler.execute(this::tick);
    }

    /**
     * Admits a database-confirmed failover grant to recovery, never directly to scheduling.
     * The request start makes the local lease budget conservative even when the database call was slow.
     */
    public boolean acceptFailover(BucketOwnershipResult result, long requestStartedNanos) {
        if (result == null || !result.isApplied() || result.getDatabaseTime() == null
                || result.getOwnership() == null || !validSession()) {
            return false;
        }
        BucketData bucket = result.getOwnership();
        if (!"RECOVERING".equals(bucket.getState()) || bucket.getTransferId() != null
                || bucket.getOwnerInstanceId() == null || !operations.isSessionGrant(bucket)) {
            return false;
        }
        long remaining = Duration.between(result.getDatabaseTime(), bucket.getLeaseExpireAt()).toNanos();
        long deadline = requestStartedNanos + remaining;
        if (remaining <= 0 || nanoTime.getAsLong() - deadline >= 0) {
            return false;
        }
        BucketWriteScope scope = new BucketWriteScope(bucket.getId(), bucket.getOwnerBrokerId(),
                bucket.getOwnerInstanceId(), bucket.getEpoch());
        synchronized (grants) {
            if (!validSession()) {
                return false;
            }
            Grant current = grants.get(bucket.getId());
            BucketWriteScope oldFence = fenced.get(bucket.getId());
            if ((current != null && current.scope.getEpoch() >= scope.getEpoch())
                    || (oldFence != null && oldFence.getEpoch() >= scope.getEpoch())) {
                return false;
            }
            fenced.remove(bucket.getId());
            grants.put(bucket.getId(), new Grant(scope, deadline, requestStartedNanos + intervalNanos,
                    false, bucket.getState()));
            nextRecovery.put(bucket.getId(), nanoTime.getAsLong());
            return true;
        }
    }

    private void tick() {
        if (closed) {
            return;
        }
        scheduleRefresh();
        try {
            scheduler.schedule(this::tick, refreshDelayNanos, TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException ignored) {
            // Shutdown won the race with this tick.
        }
    }

    long refreshDelayNanos(int count) {
        long groups = Math.max(1L, ((long) count + batchSize - 1) / batchSize);
        return Math.max(1L, Math.min(TimeUnit.SECONDS.toNanos(1), intervalNanos / groups));
    }

    /** Selects no more than one group and rotates the starting point for fairness. */
    List<BucketData> selectDueBuckets(List<BucketData> buckets, long now) {
        if (buckets.isEmpty()) {
            selectionCursor = 0;
            return List.of();
        }
        List<BucketData> due = new ArrayList<>(Math.min(batchSize, buckets.size()));
        int start = Math.floorMod(selectionCursor, buckets.size());
        int inspected = 0;
        while (inspected < buckets.size() && due.size() < batchSize) {
            int index = (start + inspected) % buckets.size();
            BucketData bucket = buckets.get(index);
            Grant grant = grants.get(bucket.getId());
            BucketWriteScope oldFence = fenced.get(bucket.getId());
            boolean mayReenter = oldFence == null || operations.isExplicitHandoff(bucket, oldFence);
            boolean needsControl = grant == null || !sameTuple(grant.scope, bucket)
                    || now - grant.nextRenew >= 0
                    || (!grant.ready && now - nextRecovery.getOrDefault(bucket.getId(), now) >= 0);
            if (mayReenter && needsControl && !inFlight.contains(bucket.getId())) {
                due.add(bucket);
                selectionCursor = (index + 1) % buckets.size();
            }
            inspected++;
        }
        if (due.isEmpty()) {
            selectionCursor = (start + 1) % buckets.size();
        }
        return due;
    }

    private void scheduleRefresh() {
        if (closed || sessionLost || !refreshing.compareAndSet(false, true)) {
            return;
        }
        submit(() -> {
            try {
                List<BucketData> buckets = operations.assignedBuckets();
                refreshDelayNanos = refreshDelayNanos(buckets.size());
                long now = nanoTime.getAsLong();
                List<BucketData> stable = new ArrayList<>();
                for (BucketData bucket : selectDueBuckets(buckets, now)) {
                    int id = bucket.getId();
                    Grant grant = grants.get(id);
                    boolean renewalDue = grant == null || !sameTuple(grant.scope, bucket)
                            || now - grant.nextRenew >= 0;
                    long recoveryDueAt = nextRecovery.getOrDefault(id, now);
                    boolean recoveryDue = grant != null && sameTuple(grant.scope, bucket) && !grant.ready
                            && now - recoveryDueAt >= 0;
                    if (renewalDue && inFlight.add(id)) {
                        if (grant != null && grant.ready && grant.allowed && sameTuple(grant.scope, bucket)
                                && "ACTIVE".equals(bucket.getState()) && !fenced.containsKey(id)) {
                            stable.add(bucket);
                            continue;
                        }
                        submit(() -> {
                            try {
                                processBucket(bucket);
                            } finally {
                                inFlight.remove(id);
                            }
                            // Activation preserves its old expiry, so renew before recovery.
                            // Continue this due batch after renewal to avoid starving recovery.
                            if (recoveryDue && reserveRecovery(id)) {
                                recoverReserved(id);
                            }
                        }, () -> inFlight.remove(id));
                    } else if (!renewalDue && recoveryDue && reserveRecovery(id)) {
                        submit(() -> recoverReserved(id), () -> recoveringAny.set(false));
                    }
                }
                for (int i = 0; i < stable.size(); i += 8) {
                    var group = List.copyOf(stable.subList(i, Math.min(i + 8, stable.size())));
                    submit(() -> renewGroup(group), () -> group.forEach(bucket -> inFlight.remove(bucket.getId())));
                }
            } catch (RuntimeException failure) {
                grants.values().forEach(grant -> grant.allowed = false);
                log("Bucket assignment refresh failed", failure);
            } finally {
                refreshing.set(false);
            }
        }, () -> refreshing.set(false));
    }

    private boolean reserveRecovery(int id) {
        Grant grant = grants.get(id);
        long now = nanoTime.getAsLong();
        if (closed || grant == null || grant.ready || !usable(grant)
                || now - nextRecovery.getOrDefault(id, now) < 0
                || !recoveringAny.compareAndSet(false, true)) {
            return false;
        }
        Grant current = grants.get(id);
        if (closed || current == null || current.ready || !usable(current)) {
            recoveringAny.set(false);
            return false;
        }
        nextRecovery.put(id, now + intervalNanos);
        return true;
    }

    private void recoverReserved(int id) {
        try {
            recover(id);
        } finally {
            recoveringAny.set(false);
        }
    }

    private void submit(Runnable task, Runnable rejected) {
        try {
            control.execute(task);
        } catch (RejectedExecutionException failure) {
            rejected.run();
        }
    }

    private void renewGroup(List<BucketData> group) {
        Map<Integer, Grant> previous = new java.util.HashMap<>();
        try {
            if (!validSession()) {
                return;
            }
            for (BucketData bucket : group) {
                Grant grant = grants.get(bucket.getId());
                if (grant != null && grant.ready && grant.allowed && sameTuple(grant.scope, bucket)
                        && !fenced.containsKey(bucket.getId())) {
                    previous.put(bucket.getId(), grant);
                }
            }
            long begin = nanoTime.getAsLong();
            var results = previous.size() < 2 ? Map.<Integer, BucketOwnershipResult>of()
                    : operations.renewActive(previous.values().stream().map(g -> g.scope).toList());
            results.forEach((id, result) -> confirmBucket(id, previous.get(id), begin, result));
            for (BucketData bucket : group) {
                if (!results.containsKey(bucket.getId())) {
                    processBucket(bucket);
                }
            }
        } catch (RuntimeException failure) {
            previous.forEach((id, grant) -> isolate(id, grant.scope));
            log("Bucket group renewal failed", failure);
        } finally {
            group.forEach(bucket -> inFlight.remove(bucket.getId()));
        }
    }

    void processBucket(BucketData bucket) {
        int id = bucket.getId();
        if (!validSession()) {
            return;
        }
        Grant previous;
        synchronized (grants) {
            previous = grants.get(id);
            if (previous != null && !sameTuple(previous.scope, bucket)) {
                if (bucket.getEpoch() <= previous.scope.getEpoch()) {
                    return;
                }
                fenced.put(id, previous.scope);
                grants.remove(id, previous);
            }
            BucketWriteScope oldFence = fenced.get(id);
            if (oldFence != null && (!operations.isExplicitHandoff(bucket, oldFence)
                    || !fenced.remove(id, oldFence))) {
                return;
            }
            previous = grants.get(id);
        }
        long begin = nanoTime.getAsLong();
        try {
            BucketOwnershipResult result = previous == null ? operations.acquire(bucket) : operations.renew(previous.scope);
            confirmBucket(id, previous, begin, result);
        } catch (RuntimeException failure) {
            if (previous != null) {
                isolate(id, previous.scope);
            }
            log("Bucket " + id + " lease confirmation failed", failure);
        }
    }

    private void confirmBucket(int id, Grant previous, long begin, BucketOwnershipResult result) {
        if (!result.isApplied()) {
            if (previous != null) {
                fence(previous.scope);
                log("Bucket " + id + " fenced: " + result.getReason(), null);
            }
            return;
        }
        BucketData data = result.getOwnership();
        BucketWriteScope scope = new BucketWriteScope(id, data.getOwnerBrokerId(), data.getOwnerInstanceId(), data.getEpoch());
        if (data.getId() != id || !operations.isSessionGrant(data)) {
            fence(previous == null ? scope : previous.scope);
            log("Bucket " + id + " returned a different session grant", null);
            return;
        }
        if (previous != null && !previous.scope.sameGrant(scope)) {
            fence(previous.scope);
            log("Bucket " + id + " grant changed", null);
            return;
        }
        long budget = Duration.between(result.getDatabaseTime(), data.getLeaseExpireAt()).toNanos();
        if (budget <= 0) {
            fence(scope);
            return;
        }
        long nextRenew = previous == null ? begin + intervalNanos : previous.nextRenew + intervalNanos;
        if (begin - nextRenew >= 0) {
            nextRenew = begin + intervalNanos;
        }
        Grant grant = new Grant(scope, begin + budget, nextRenew,
                previous != null && previous.ready, data.getState());
        if (closed || sessionLost || fenced.containsKey(id)) {
            return;
        }
        synchronized (grants) {
            grants.compute(id, (key, current) -> {
                if (closed || sessionLost || fenced.containsKey(id)) {
                    return current;
                }
                if (current != null && !current.scope.sameGrant(scope)) {
                    return current;
                }
                if (current != null && current.ready) {
                    return new Grant(scope, grant.deadline, grant.nextRenew, true, data.getState());
                }
                return grant;
            });
            if (grants.get(id) != null && grants.get(id).scope.sameGrant(scope)) {
                nextRecovery.putIfAbsent(id, begin);
            }
        }
        log("Bucket " + id + " lease confirmed", null);
        if (!started && previous == null) {
            recover(id);
        }
    }

    private void recover(int id) {
        Grant grant = grants.get(id);
        if (grant == null || !usable(grant)) {
            return;
        }
        boolean controlClaimed = false;
        try {
            recoveryScope.set(grant.scope);
            if (recovery == null) {
                operations.recover(grant.scope);
            } else {
                if (!recovery.test(grant.scope)) {
                    return;
                }
            }
            if (started) {
                if (!inFlight.add(id)) {
                    return;
                }
                controlClaimed = true;
            }
            long begin = nanoTime.getAsLong();
            BucketOwnershipResult result = "RECOVERING".equals(grant.state)
                    ? operations.activate(grant.scope) : operations.renew(grant.scope);
            if (!result.isApplied()) {
                fence(grant.scope);
                return;
            }
            BucketData data = result.getOwnership();
            BucketWriteScope confirmed = new BucketWriteScope(id, data.getOwnerBrokerId(), data.getOwnerInstanceId(), data.getEpoch());
            if (!grant.scope.sameGrant(confirmed)) {
                fence(grant.scope);
                return;
            }
            long budget = Duration.between(result.getDatabaseTime(), data.getLeaseExpireAt()).toNanos();
            if (budget <= 0) {
                fence(grant.scope);
                return;
            }
            synchronized (grants) {
                grants.computeIfPresent(id, (key, current) -> !closed && !sessionLost
                        && !fenced.containsKey(id) && current.scope.sameGrant(confirmed)
                        ? new Grant(confirmed, begin + budget, current.nextRenew, true, data.getState()) : current);
            }
        } catch (RuntimeException failure) {
            isolate(id, grant.scope);
            log("Bucket " + id + " recovery failed", failure);
        } finally {
            if (controlClaimed) {
                inFlight.remove(id);
            }
            recoveryScope.remove();
        }
    }

    private void isolate(int id, BucketWriteScope scope) {
        grants.computeIfPresent(id, (key, current) -> {
            if (current.scope.sameGrant(scope)) {
                current.allowed = false;
            }
            return current;
        });
    }

    private void fence(BucketWriteScope scope) {
        synchronized (grants) {
            int id = scope.getBucketId();
            Grant current = grants.get(id);
            BucketWriteScope oldFence = fenced.get(id);
            if ((current != null && !current.scope.sameGrant(scope))
                    || (oldFence != null && oldFence.getEpoch() > scope.getEpoch())) {
                return;
            }
            fenced.put(id, scope);
            if (current != null) {
                grants.remove(id, current);
            }
        }
    }

    private static boolean sameTuple(BucketWriteScope scope, BucketData bucket) {
        return scope.getBucketId() == bucket.getId()
                && scope.getBrokerId().equals(bucket.getOwnerBrokerId())
                && scope.getInstanceId().equals(bucket.getOwnerInstanceId())
                && scope.getEpoch() == bucket.getEpoch();
    }

    private boolean validSession() {
        if (closed || sessionLost) {
            return false;
        }
        if (!operations.sessionValid()) {
            sessionLost = true;
            grants.clear();
            return false;
        }
        return true;
    }

    private boolean usable(Grant grant) {
        return validSession() && locallyUsable(grant);
    }

    private boolean locallyUsable(Grant grant) {
        return !closed && !sessionLost && !fenced.containsKey(grant.scope.getBucketId()) && grant.allowed
                && nanoTime.getAsLong() - grant.deadline < 0;
    }

    /** Scrapes never call validSession(), which would probe MySQL and mutate grant state. */
    public long observedOwnedBuckets() {
        if (closed || sessionLost) {
            return 0;
        }
        long now = nanoTime.getAsLong();
        return grants.values().stream().filter(grant -> grant.ready && grant.allowed
                && !fenced.containsKey(grant.scope.getBucketId()) && now - grant.deadline < 0).count();
    }

    @Override
    public Optional<BucketWriteScope> currentScope(int bucketId) {
        Grant grant = grants.get(bucketId);
        return grant != null && grant.ready && usable(grant) ? Optional.of(grant.scope) : Optional.empty();
    }

    @Override
    public boolean isCurrent(BucketWriteScope scope) {
        return validSession() && isLocallyCurrent(scope);
    }

    @Override
    public boolean isLocallyCurrent(BucketWriteScope scope) {
        Grant grant = grants.get(scope.getBucketId());
        return grant != null && grant.scope.sameGrant(scope) && locallyUsable(grant)
                && (grant.ready || scope.sameGrant(recoveryScope.get()));
    }

    @Override
    public synchronized void close() {
        closed = true;
        grants.clear();
        scheduler.shutdownNow();
        control.shutdownNow();
        ExecutorShutdown.awaitTermination(scheduler, Duration.ofSeconds(15));
        ExecutorShutdown.awaitTermination(control, Duration.ofSeconds(15));
        grants.clear();
        nextRecovery.clear();
    }

    private static void log(String message, Throwable failure) {
        System.Logger logger = System.getLogger(BucketLeaseManager.class.getName());
        if (failure == null) {
            logger.log(System.Logger.Level.INFO, message);
        } else {
            logger.log(System.Logger.Level.WARNING, message, failure);
        }
    }

    private static final class Grant {
        private final BucketWriteScope scope;
        private final long deadline;
        private final long nextRenew;
        private final boolean ready;
        private final String state;
        private volatile boolean allowed = true;

        private Grant(BucketWriteScope scope, long deadline, long nextRenew, boolean ready, String state) {
            this.scope = scope;
            this.deadline = deadline;
            this.nextRenew = nextRenew;
            this.ready = ready;
            this.state = state;
        }
    }
}
