package dev.asteria.server;

import dev.asteria.broker.task.TaskService;
import dev.asteria.broker.task.RecoveryScanner;
import dev.asteria.broker.trigger.ScheduleService;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.BrokerSession;
import dev.asteria.broker.cluster.BucketLeaseManager;
import dev.asteria.broker.cluster.BrokerFailoverScanner;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.JdbcRebalanceStore;
import org.springframework.context.SmartLifecycle;

import java.time.Instant;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Starts scanning only after exclusive identity, Bucket initialization and RPC startup. */
public final class BrokerRuntime implements SmartLifecycle {
    private final BrokerProperties properties;
    private final BrokerSession session;
    private final BucketLeaseManager manager;
    private final JdbcBucketStore buckets;
    private final JdbcTaskStore store;
    private final TaskService tasks;
    private final ScheduleService schedules;
    private final RpcServer rpc;
    private final RecoveryScanner recovery;
    private final BrokerFailoverScanner failover;
    private final JdbcRebalanceStore rebalance;
    private final RebalanceController controller;
    private final ScheduledExecutorService maintenance = Executors.newSingleThreadScheduledExecutor(
            new NamedThreads("broker-cluster"));
    private volatile boolean running;
    private volatile boolean starting;
    private volatile Thread maintenanceThread;
    private volatile boolean identityLost;
    private volatile String httpAddress;
    private volatile boolean applicationReady;
    private volatile boolean shutdownComplete;
    private final java.util.concurrent.atomic.AtomicBoolean candidatePublished = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean rebalancePublished = new java.util.concurrent.atomic.AtomicBoolean();
    private Instant nextHeartbeat = Instant.EPOCH;

    public BrokerRuntime(BrokerProperties properties, BrokerSession session, JdbcBucketStore buckets,
                         JdbcTaskStore store, TaskService tasks, ScheduleService schedules, RpcServer rpc,
                         String httpAddress, RecoveryScanner recovery, BucketLeaseManager manager) {
        this(properties, session, buckets, store, tasks, schedules, rpc, httpAddress, recovery, manager, null);
    }

    public BrokerRuntime(BrokerProperties properties, BrokerSession session, JdbcBucketStore buckets,
                         JdbcTaskStore store, TaskService tasks, ScheduleService schedules, RpcServer rpc,
                         String httpAddress, RecoveryScanner recovery, BucketLeaseManager manager,
                         BrokerFailoverScanner failover) {
        this(properties, session, buckets, store, tasks, schedules, rpc, httpAddress, recovery, manager, failover, null);
    }

    public BrokerRuntime(BrokerProperties properties, BrokerSession session, JdbcBucketStore buckets,
                         JdbcTaskStore store, TaskService tasks, ScheduleService schedules, RpcServer rpc,
                         String httpAddress, RecoveryScanner recovery, BucketLeaseManager manager,
                         BrokerFailoverScanner failover, JdbcRebalanceStore rebalance) {
        this(properties, session, buckets, store, tasks, schedules, rpc, httpAddress, recovery, manager,
                failover, rebalance, null);
    }

    public BrokerRuntime(BrokerProperties properties, BrokerSession session, JdbcBucketStore buckets,
                         JdbcTaskStore store, TaskService tasks, ScheduleService schedules, RpcServer rpc,
                         String httpAddress, RecoveryScanner recovery, BucketLeaseManager manager,
                         BrokerFailoverScanner failover, JdbcRebalanceStore rebalance, RebalanceController controller) {
        this.properties = properties;
        this.session = session;
        this.manager = manager;
        this.buckets = buckets;
        this.store = store;
        this.tasks = tasks;
        this.schedules = schedules;
        this.rpc = rpc;
        this.recovery = recovery;
        this.failover = failover;
        this.rebalance = rebalance;
        this.controller = controller;
        session.guardClose(() -> shutdownComplete);
        if (failover != null) {
            failover.permitWhile(() -> applicationReady && properties.isFailoverEnabled() && isReady());
        }
        recovery.permitWhile(this::isReady);
        this.httpAddress = httpAddress;
        // The store probes the session on its own connection at each authorization boundary.
        store.permitWhile(() -> (starting || running) && !identityLost);
        tasks.permitWhile(this::isReady);
        schedules.permitWhile(this::isReady);
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        try {
            starting = true;
            if (!session.isValid()) {
                throw new IllegalStateException("Broker identity unavailable");
            }
            buckets.advertise(session, httpAddress);
            rpc.start();
            manager.startRecovery(store::recoverOwnedBucket);
            tasks.start();
            schedules.start();
            maintenance.scheduleWithFixedDelay(this::maintain, 0, 1, TimeUnit.SECONDS);
            running = true;
            starting = false;
            if (controller != null) {
                controller.start(this::isReady, () -> applicationReady && isReady());
            }
            recovery.start();
        } catch (RuntimeException failure) {
            stop();
            throw failure;
        }
    }

    /** A lost lock is latched for this process; reconnect never silently reactivates it. */
    public boolean isReady() {
        return running && identityAvailable();
    }

    boolean rebalanceReadyAllowed() {
        return applicationReady && properties.isRebalanceEnabled() && isReady();
    }

    /** Cancels retirement while serialized with readiness publication and shutdown. */
    public synchronized void cancelRetirement() {
        if (!isReady()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "Broker is not ready");
        }
        boolean ready = rebalanceReadyAllowed();
        if (ready) {
            // Set before the transaction: an exception can follow a successful commit.
            rebalancePublished.set(true);
        }
        try {
            rebalance.cancelDrain(session, ready);
            if (!isReady()) {
                throw new org.springframework.web.server.ResponseStatusException(
                        org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "Broker identity unavailable");
            }
        } catch (RuntimeException failure) {
            if (!isReady()) {
                // A concurrent withdrawal may have timed out while this transaction held the member row.
                // Reissue after COMMIT even when the publication latches were already cleared.
                forceWithdrawCandidate();
            } else {
                withdrawRebalance();
            }
            throw failure;
        }
    }

    boolean localActivityIdle() {
        return tasks.activity().isIdle();
    }

    private boolean identityAvailable() {
        if ((!starting && !running) || identityLost) {
            return false;
        }
        if (!session.isValid()) {
            identityLost = true;
            withdrawCandidate();
            return false;
        }
        return true;
    }

    public void advertise(String address) {
        httpAddress = address;
        if (isReady()) {
            buckets.advertise(session, address);
        }
    }

    /** Publishes candidate readiness only after the real HTTP application is ready. */
    public synchronized void applicationReady(String address) {
        if (!isReady() || applicationReady) {
            return;
        }
        advertise(address);
        applicationReady = true;
        try {
            if (properties.isRebalanceEnabled() && rebalance != null) {
                rebalancePublished.set(true);
                rebalance.setReady(session, true);
            }
            if (properties.isFailoverEnabled() && failover != null) {
                candidatePublished.set(true);
                buckets.setFailoverReady(session, true);
            }
            // Identity can be lost after COMMIT but before the publication call returns.
            if (!isReady()) {
                withdrawCandidate();
                return;
            }
            if (properties.isFailoverEnabled() && failover != null) {
                failover.start();
            }
        } catch (RuntimeException failure) {
            withdrawCandidate();
            throw failure;
        }
    }

    private void withdrawCandidate() {
        applicationReady = false;
        if (candidatePublished.getAndSet(false)) {
            try {
                buckets.setFailoverReady(session, false);
            } catch (RuntimeException failure) {
                System.getLogger(BrokerRuntime.class.getName()).log(System.Logger.Level.WARNING,
                        "Cannot persist candidate withdrawal; local failover is disabled", failure);
            }
        }
        withdrawRebalance();
    }

    private void withdrawRebalance() {
        if (rebalancePublished.getAndSet(false) && rebalance != null) {
            try {
                rebalance.setReady(session, false);
            } catch (RuntimeException failure) {
                System.getLogger(BrokerRuntime.class.getName()).log(System.Logger.Level.WARNING,
                        "Cannot persist rebalance withdrawal", failure);
            }
        }
    }

    private void forceWithdrawCandidate() {
        applicationReady = false;
        candidatePublished.set(false);
        rebalancePublished.set(false);
        try {
            buckets.setFailoverReady(session, false);
        } catch (RuntimeException failure) {
            System.getLogger(BrokerRuntime.class.getName()).log(System.Logger.Level.WARNING,
                    "Cannot persist candidate withdrawal after cancellation", failure);
        }
        if (rebalance != null) {
            try {
                rebalance.setReady(session, false);
            } catch (RuntimeException failure) {
                System.getLogger(BrokerRuntime.class.getName()).log(System.Logger.Level.WARNING,
                        "Cannot persist rebalance withdrawal after cancellation", failure);
            }
        }
    }

    private void maintain() {
        maintenanceThread = Thread.currentThread();
        try {
            if (!isReady()) {
                return;
            }
            Instant now = Instant.now();
            if (!now.isBefore(nextHeartbeat)) {
                buckets.heartbeat(session);
                nextHeartbeat = now.plusSeconds(3);
            }
            if (controller == null) {
                buckets.advanceTransfers(session, now, tasks.activity()::isIdle, manager);
            }
        } catch (RuntimeException failure) {
            System.getLogger(BrokerRuntime.class.getName()).log(System.Logger.Level.ERROR,
                    "Cluster maintenance failed; ownership remains unchanged", failure);
        }
    }

    @Override
    public synchronized void stop() {
        if (shutdownComplete) {
            return;
        }
        if (Thread.currentThread() == maintenanceThread) {
            throw new IllegalStateException("Broker stop must run outside cluster maintenance");
        }
        running = false;
        starting = false;
        withdrawCandidate();
        maintenance.shutdownNow();
        RuntimeException shutdownFailure = null;
        Runnable[] shutdownSteps = {
                // JDBC uses a 10s transaction timeout; allow interrupted work to finish.
                () -> ExecutorShutdown.awaitTermination(maintenance, Duration.ofSeconds(15)),
                () -> { if (controller != null) { controller.close(); } },
                () -> { if (failover != null) { failover.close(); } },
                manager::close,
                recovery::close,
                schedules::close,
                tasks::close,
                rpc::close
        };
        for (Runnable shutdownStep : shutdownSteps) {
            try {
                shutdownStep.run();
            } catch (RuntimeException failure) {
                if (shutdownFailure == null) {
                    shutdownFailure = failure;
                } else {
                    shutdownFailure.addSuppressed(failure);
                }
            }
        }
        if (shutdownFailure != null) {
            throw shutdownFailure;
        }
        shutdownComplete = true;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
