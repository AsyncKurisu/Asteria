package dev.asteria.server;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.broker.cluster.BucketLeaseManager;
import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.JdbcRebalanceStore;
import dev.asteria.storage.RebalanceLease;
import dev.asteria.storage.RebalanceMigrationPolicy;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/** Runs coordinator checks, coordinator renewal and source handoffs in isolated bounded lanes. */
public final class RebalanceController implements AutoCloseable {
    private final JdbcRebalanceStore store;
    private final JdbcBucketStore buckets;
    private final BrokerSession session;
    private final BucketLeaseManager manager;
    private final BucketActivity activity;
    private final BrokerProperties properties;
    private final RebalanceMigrationPolicy policy;
    private final ScheduledExecutorService check = executor("rebalance-check");
    private final ScheduledExecutorService renew = executor("rebalance-renew");
    private final ScheduledExecutorService source = executor("rebalance-source");
    private final AtomicLong term = new AtomicLong();
    private volatile BooleanSupplier available = () -> false;
    private volatile BooleanSupplier coordinatorAllowed = () -> false;
    private boolean started;

    public RebalanceController(JdbcRebalanceStore store, JdbcBucketStore buckets, BrokerSession session,
                               BucketLeaseManager manager, BucketActivity activity, BrokerProperties properties,
                               RebalanceMigrationPolicy policy) {
        this.store = store;
        this.buckets = buckets;
        this.session = session;
        this.manager = manager;
        this.activity = activity;
        this.properties = properties;
        this.policy = policy;
        session.guardClose(() -> check.isTerminated() && renew.isTerminated() && source.isTerminated());
    }

    private static ScheduledExecutorService executor(String name) {
        return Executors.newSingleThreadScheduledExecutor(new NamedThreads(name));
    }

    public synchronized void start(BooleanSupplier available, BooleanSupplier coordinatorAllowed) {
        if (started) {
            return;
        }
        this.available = available;
        this.coordinatorAllowed = coordinatorAllowed;
        started = true;
        check.scheduleWithFixedDelay(() -> safely(this::check), 0,
                properties.getRebalanceCheckInterval().toMillis(), TimeUnit.MILLISECONDS);
        renew.scheduleWithFixedDelay(() -> safely(this::renew), 0,
                properties.getRebalanceRenewInterval().toMillis(), TimeUnit.MILLISECONDS);
        source.scheduleWithFixedDelay(() -> safely(this::source), 0,
                properties.getRebalanceMigrationInterval().toMillis(), TimeUnit.MILLISECONDS);
    }

    private void check() {
        if (!properties.isRebalanceEnabled() || !coordinatorAllowed.getAsBoolean()) {
            term.set(0);
            return;
        }
        // acquireLease reads back an existing term or creates one under DB-time validation.
        RebalanceLease lease = store.acquireLease(session, properties.getRebalanceLeaseDuration());
        if (lease == null) {
            term.set(0);
            return;
        }
        long epoch = lease.getCoordinationEpoch();
        term.set(epoch);
        if (store.refreshPlan(session, epoch, properties.getRebalanceMembershipStableDuration())) {
            store.reserveReady(session, epoch, policy);
        }
    }

    private void renew() {
        long epoch = term.get();
        if (epoch != 0 && (!coordinatorAllowed.getAsBoolean()
                || !store.renewLease(session, epoch, properties.getRebalanceLeaseDuration()))) {
            term.compareAndSet(epoch, 0);
        }
    }

    private void source() {
        if (!available.getAsBoolean()) {
            return;
        }
        if (properties.isRebalanceEnabled() || store.isDraining(session)) {
            buckets.processRebalance(session, manager, activity::isIdle);
        } else {
            buckets.advanceTransfers(session, Instant.now(), activity::isIdle, manager);
        }
    }

    private void safely(Runnable operation) {
        try {
            operation.run();
        } catch (RuntimeException failure) {
            // An uncertain commit is reconciled by the next DB-validated acquire/read, never by a local term.
            term.set(0);
            System.getLogger(RebalanceController.class.getName()).log(System.Logger.Level.WARNING,
                    "Rebalance maintenance failed; durable state will be rechecked", failure);
        }
    }

    @Override
    public synchronized void close() {
        check.shutdownNow();
        renew.shutdownNow();
        source.shutdownNow();
        RuntimeException failure = null;
        for (ScheduledExecutorService lane : java.util.List.of(check, renew, source)) {
            try {
                ExecutorShutdown.awaitTermination(lane, Duration.ofSeconds(15));
            } catch (RuntimeException timeout) {
                if (failure == null) {
                    failure = timeout;
                } else {
                    failure.addSuppressed(timeout);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
