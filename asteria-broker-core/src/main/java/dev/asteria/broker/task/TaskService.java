package dev.asteria.broker.task;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.broker.worker.AdaptiveLoad;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.broker.worker.selection.AdaptiveSettings;
import dev.asteria.broker.worker.selection.AdmissionSettings;
import dev.asteria.broker.worker.selection.DispatchOptions;
import dev.asteria.broker.worker.selection.WorkerSelectionService;
import dev.asteria.common.json.Json;
import dev.asteria.common.metrics.Telemetry;
import dev.asteria.common.metrics.Telemetry.Count;
import dev.asteria.common.metrics.Telemetry.Latency;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.protocol.payload.*;
import dev.asteria.remote.Connection;
import dev.asteria.remote.RpcHandler;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.RunData;
import dev.asteria.storage.ScopedTaskCandidate;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskEvent;
import dev.asteria.storage.TaskTransitionResult;
import dev.asteria.storage.BucketWriteScope;
import dev.asteria.storage.BrokerFencedException;
import dev.asteria.storage.DelayReason;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Owner-scoped dispatch and report handling; no automatic execution replay. */
public final class TaskService implements RpcHandler, AutoCloseable {
    private static final int DISPATCH_SCAN_LIMIT = 64;
    private final JdbcTaskStore store;
    private final WorkerRegistry workers;
    private final WorkerSelectionService selection;
    private final boolean admissionEnabled;
    private final DelaySettings delaySettings;
    private final boolean prefetchEnabled;
    private final DelayScanner delayScanner;
    private final Telemetry telemetry;
    private final AdmissionMetrics admissionMetrics;
    private final Clock clock;
    private final Duration requestTimeout;
    private final Duration stopConfirmationTimeout;
    private final ThreadPoolExecutor dispatcher;
    private final ScheduledThreadPoolExecutor maintenance;
    private volatile Thread maintenanceThread;
    private final BucketActivity activity = new BucketActivity();
    private final java.util.Set<String> queuedTasks = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private volatile java.util.function.BooleanSupplier permitted = () -> true;
    private final java.util.concurrent.atomic.AtomicBoolean started = new java.util.concurrent.atomic.AtomicBoolean();
    private TaskData readyCursor;
    private TaskData retryCursor;
    private Instant retryDueThrough;
    private boolean retryPageFirst;

    public TaskService(JdbcTaskStore store, WorkerRegistry workers, Clock clock, Duration requestTimeout) {
        this(store, workers, clock, requestTimeout, Duration.ofSeconds(30));
    }

    public TaskService(JdbcTaskStore store, WorkerRegistry workers, Clock clock, Duration requestTimeout,
                       Duration stopConfirmationTimeout) {
        this(store, workers, clock, requestTimeout, stopConfirmationTimeout, AdaptiveSettings.defaults());
    }

    /** Configures the Broker-local adaptive policy independently of published strategy selection. */
    public TaskService(JdbcTaskStore store, WorkerRegistry workers, Clock clock, Duration requestTimeout,
                       Duration stopConfirmationTimeout, AdaptiveSettings adaptiveSettings) {
        this(store, workers, clock, requestTimeout, stopConfirmationTimeout, adaptiveSettings,
                AdmissionSettings.defaults());
    }

    /** Configures Broker admission and the optional Adaptive strategy before Attempt allocation. */
    public TaskService(JdbcTaskStore store, WorkerRegistry workers, Clock clock, Duration requestTimeout,
                       Duration stopConfirmationTimeout, AdaptiveSettings adaptiveSettings,
                       AdmissionSettings admissionSettings) {
        this(store, workers, clock, requestTimeout, stopConfirmationTimeout, adaptiveSettings, admissionSettings,
                DelaySettings.defaults());
    }

    /** Configures admission and its persisted capacity delays. */
    public TaskService(JdbcTaskStore store, WorkerRegistry workers, Clock clock, Duration requestTimeout,
                       Duration stopConfirmationTimeout, AdaptiveSettings adaptiveSettings,
                       AdmissionSettings admissionSettings, DelaySettings delaySettings) {
        this(store, workers, clock, requestTimeout, stopConfirmationTimeout, adaptiveSettings, admissionSettings,
                delaySettings, new AdmissionMetrics());
    }

    /** Shares the Broker's admission counts with the HTTP admission gate. */
    public TaskService(JdbcTaskStore store, WorkerRegistry workers, Clock clock, Duration requestTimeout,
                       Duration stopConfirmationTimeout, AdaptiveSettings adaptiveSettings,
                       AdmissionSettings admissionSettings, DelaySettings delaySettings, AdmissionMetrics admissionMetrics) {
        this.store = Objects.requireNonNull(store);
        this.workers = Objects.requireNonNull(workers);
        this.admissionMetrics = Objects.requireNonNull(admissionMetrics);
        admissionEnabled = Objects.requireNonNull(admissionSettings).isEnabled();
        prefetchEnabled = admissionSettings.isPrefetchEnabled();
        selection = new WorkerSelectionService(workers, adaptiveSettings, admissionSettings);
        this.delaySettings = Objects.requireNonNull(delaySettings);
        this.clock = Objects.requireNonNull(clock);
        this.requestTimeout = Objects.requireNonNull(requestTimeout);
        this.stopConfirmationTimeout = Objects.requireNonNull(stopConfirmationTimeout);
        if (requestTimeout.toMillis() < 1) {
            throw new IllegalArgumentException("Positive request timeout required");
        }
        if (stopConfirmationTimeout.isNegative() || stopConfirmationTimeout.isZero()) {
            throw new IllegalArgumentException("Positive stop confirmation timeout required");
        }
        dispatcher = new ThreadPoolExecutor(4, 4, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(256), new NamedThreads("task-dispatch"), new ThreadPoolExecutor.AbortPolicy());
        maintenance = new ScheduledThreadPoolExecutor(1, new NamedThreads("task-maintenance"));
        maintenance.setRemoveOnCancelPolicy(true);
        delayScanner = new DelayScanner(store, activity, delaySettings, this::isActive,
                prefetchEnabled ? () -> selection.delayedReleaseLimit(dispatchPageLimit()) : null,
                (task, scope) -> enqueue(null, task, scope));
        telemetry = store.observations().telemetry();
        telemetry.gauge("broker.pending.dispatches", this::pendingDispatches);
        admissionMetrics.bind(telemetry);
    }

    /** Starts only after this Broker owns its identity lock and RPC listener. */
    public void start() {
        if (started.compareAndSet(false, true)) {
            maintenance.scheduleWithFixedDelay(this::maintainSafely, 100, 100, TimeUnit.MILLISECONDS);
            maintenance.scheduleWithFixedDelay(this::logAdmissionMetrics, 30, 30, TimeUnit.SECONDS);
            delayScanner.start();
        }
    }

    public void permitWhile(java.util.function.BooleanSupplier permitted) {
        this.permitted = Objects.requireNonNull(permitted);
    }

    /** Whether this Broker has completed startup and still owns its identity. */
    public boolean isActive() {
        return permitted.getAsBoolean();
    }

    public BucketActivity activity() {
        return activity;
    }

    public void dispatch(RunData run) {
        BucketWriteScope scope = run.getScope();
        // enqueue checks the session and captured grant for each eligible Task.
        if (scope == null || !store.getBrokerId().equals(run.getBrokerId())) {
            return;
        }
        for (var job : run.getJobs()) {
            for (TaskData task : job.getTasks()) {
                boolean retryDue = "RETRY_WAIT".equals(task.getStatus()) && task.getNextRetryAt() != null
                        && !task.getNextRetryAt().isAfter(clock.instant());
                if (!"READY".equals(task.getStatus()) && !retryDue) {
                    continue;
                }
                enqueue(run, task, scope);
            }
        }
    }

    private void enqueue(RunData run, TaskData task, BucketWriteScope scope) {
        if (queuedTasks.contains(task.getId()) || !permitted.getAsBoolean()
                || !store.isScopeCurrent(scope) || !queuedTasks.add(task.getId())) {
            return;
        }
        Dispatch operation = new Dispatch(run, task, scope);
        try {
            dispatcher.execute(operation);
        } catch (RejectedExecutionException rejected) {
            try {
                if (admissionEnabled && !dispatcher.isShutdown()) {
                    defer(task, scope, DelayReason.BROKER_DISPATCH_QUEUE_FULL);
                } else if (!admissionEnabled) {
                    store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.ROUTING_FAILED, task, null,
                            clock.instant(), "Broker dispatch queue unavailable").withScope(scope));
                }
            } finally {
                operation.finished();
            }
        }
    }

    private Duration capacityDelay(TaskData task) {
        return prefetchEnabled ? delaySettings.graduatedDelay(task.getDelayCount()) : delaySettings.nextDelay();
    }

    private void defer(TaskData task, BucketWriteScope scope, DelayReason reason) {
        if (!permitted.getAsBoolean() || !store.isScopeCurrent(scope)) {
            return;
        }
        try {
            admissionMetrics.capacityTransition(
                    store.applyTaskEvent(TaskEvent.capacityDelay(task, reason, capacityDelay(task)).withScope(scope)));
        } catch (RuntimeException failure) {
            // A failed capacity-delay write does not provide a business failure fact.
            System.getLogger(TaskService.class.getName()).log(System.Logger.Level.WARNING,
                    "Could not defer Task " + task.getId(), failure);
        }
    }

    /** Resolves a target snapshot from the exact published revision inside Run creation transactions. */
    public List<String> broadcastTargets(String configurationJson) {
        ExecutorConfiguration configuration = Json.read(configurationJson, ExecutorConfiguration.class);
        if ("WORKFLOW".equals(configuration.getTargetType())) {
            return null;
        }
        if (!"BROADCAST".equals(configuration.getExecutionMode())) {
            return null;
        }
        return selection.broadcastTargetIds(configuration);
    }

    public int pendingDispatches() {
        return dispatcher.getActiveCount() + dispatcher.getQueue().size();
    }

    @Override
    public CompletionStage<? extends Payload> handle(Connection connection, ProtocolMessage request) {
        if (request.getType() == MessageType.REGISTER || request.getType() == MessageType.HEARTBEAT) {
            return workers.handle(connection, request);
        }
        if (request.getType() == MessageType.LEASE_RENEW) {
            return CompletableFuture.completedFuture(renewLease(connection, (LeaseRenew) request.getPayload()));
        }
        if (!(request.getPayload() instanceof AttemptPayload identity)) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unsupported task request"));
        }
        if (!permitted.getAsBoolean()) {
            return CompletableFuture.completedFuture(reportAck(identity, ReportDisposition.REJECTED,
                    "Broker is not active", "BROKER_FENCED"));
        }
        try {
            var run = store.routeForTask(identity.getTaskId());
            if (run.getScope() == null) {
                return CompletableFuture.completedFuture(reportAck(identity, ReportDisposition.REJECTED,
                        "Bucket authorization unavailable", "BROKER_FENCED"));
            }
            try (var processing = activity.begin(run.getBucketId())) {
                TaskEvent event = reportEvent(request).withScope(run.getScope());
                var binding = workers.boundLoad(connection, event.getWorkerId());
                if (binding.isEmpty()) {
                    return CompletableFuture.completedFuture(reportAck(identity, ReportDisposition.REJECTED,
                            "Worker connection mismatch"));
                }
                Instant finished = switch (request.getType()) {
                    case TASK_SUCCESS -> ((TaskSuccess) request.getPayload()).getReportedAt();
                    case TASK_FAILED -> ((TaskFailed) request.getPayload()).getReportedAt();
                    default -> null;
                };
                TaskTransitionResult result = store.applyTaskEvent(event, finished);
                if ("STALE_ATTEMPT".equals(result.getRejectionCode())) {
                    telemetry.increment(Count.STALE_ATTEMPT_CALLBACK_REJECTED);
                }
                if (telemetry.logging() && !result.isAccepted()) {
                    telemetry.event("callback_rejected", "runId", run.getId(), "taskId", identity.getTaskId(),
                            "executionId", identity.getExecutionId(), "attemptNo", identity.getAttemptNo(),
                            "workerId", event.getWorkerId(), "reason", result.getRejectionCode());
                }
                if (event.getType() == TaskEvent.Type.FAILED && result.isApplied()
                        && "RETRY_WAIT".equals(result.getTask().getStatus())) {
                    admissionMetrics.businessFailureRetried();
                }
                if (result.getRejectionCode() != null) {
                    System.getLogger(TaskService.class.getName()).log(System.Logger.Level.WARNING,
                            "Attempt report rejected: code={0}, taskId={1}, executionId={2}, attemptNo={3}, token={4}",
                            result.getRejectionCode(), identity.getTaskId(), identity.getExecutionId(),
                            identity.getAttemptNo(), identity.getFencingToken());
                }
                if (result.isApplied() && request.getType() != MessageType.TASK_STARTED) {
                    binding.get().finish(identity.getTaskId(), identity.getFencingToken());
                    if (run.isMultiTask() || "RETRY_WAIT".equals(result.getTask().getStatus())) {
                        dispatch(store.getRun(run.getId()));
                    }
                }
                return CompletableFuture.completedFuture(reportAck(identity,
                        ReportDisposition.valueOf(result.getDisposition().name()), result.getMessage(), result.getRejectionCode()));
            }
        } catch (java.util.NoSuchElementException | org.springframework.dao.EmptyResultDataAccessException missing) {
            return CompletableFuture.completedFuture(reportAck(identity, ReportDisposition.REJECTED, "Task not found"));
        } catch (BrokerFencedException | org.springframework.dao.DataAccessException unavailable) {
            return CompletableFuture.completedFuture(reportAck(identity, ReportDisposition.REJECTED,
                    "Bucket authorization unavailable", "BROKER_FENCED"));
        }
    }

    private ReportAck reportAck(AttemptPayload identity, ReportDisposition disposition, String message) {
        return reportAck(identity, disposition, message, null);
    }

    private ReportAck reportAck(AttemptPayload identity, ReportDisposition disposition, String message, String rejectionCode) {
        return new ReportAck(identity.getTaskId(), identity.getExecutionId(), identity.getAttemptNo(),
                identity.getFencingToken(), disposition, message, rejectionCode);
    }

    private LeaseRenewAck renewLease(Connection connection, LeaseRenew request) {
        dev.asteria.storage.LeaseRenewalResult result;
        if (!permitted.getAsBoolean()) {
            return rejectedRenewal(request, "Broker is not active", "BROKER_FENCED");
        }
        if (!workers.isBound(connection, request.getWorkerId())) {
            return rejectedRenewal(request, "Broker inactive or Worker connection mismatch");
        }
        try {
            var run = store.routeForTask(request.getTaskId());
            try (var processing = activity.begin(run.getBucketId())) {
                result = store.renewLease(new dev.asteria.storage.LeaseRenewal(request.getTaskId(), request.getJobId(),
                        request.getExecutionId(), request.getAttemptNo(), request.getWorkerId(),
                        Long.parseLong(request.getFencingToken()), request.getRenewSeq()), run.getScope());
            }
        } catch (java.util.NoSuchElementException | org.springframework.dao.EmptyResultDataAccessException missing) {
            return rejectedRenewal(request, "Task not found");
        } catch (BrokerFencedException | org.springframework.dao.DataAccessException unavailable) {
            return rejectedRenewal(request, "Bucket authorization unavailable", "BROKER_FENCED");
        }
        return new LeaseRenewAck(request.getTaskId(), request.getExecutionId(), request.getAttemptNo(),
                request.getFencingToken(), request.getRenewSeq(),
                ReportDisposition.valueOf(result.getDisposition().name()), result.getLeaseExpireAt(),
                result.getRemainingLeaseMillis(), result.getMessage(), result.getRejectionCode());
    }

    private LeaseRenewAck rejectedRenewal(LeaseRenew request, String message) {
        return rejectedRenewal(request, message, null);
    }

    private LeaseRenewAck rejectedRenewal(LeaseRenew request, String message, String rejectionCode) {
        return new LeaseRenewAck(request.getTaskId(), request.getExecutionId(), request.getAttemptNo(),
                request.getFencingToken(), request.getRenewSeq(), ReportDisposition.REJECTED, null, null,
                message, rejectionCode);
    }

    private TaskEvent reportEvent(ProtocolMessage request) {
        Instant now = clock.instant();
        return switch (request.getType()) {
            case TASK_STARTED -> {
                TaskStarted value = (TaskStarted) request.getPayload();
                yield TaskEvent.report(TaskEvent.Type.STARTED, value.getTaskId(), value.getJobId(),
                        value.getExecutionId(), value.getAttemptNo(), Long.parseLong(value.getFencingToken()), value.getWorkerId(), now,
                        null, null, null, false, null);
            }
            case TASK_SUCCESS -> {
                TaskSuccess value = (TaskSuccess) request.getPayload();
                yield TaskEvent.report(TaskEvent.Type.SUCCESS, value.getTaskId(), value.getJobId(),
                        value.getExecutionId(), value.getAttemptNo(), Long.parseLong(value.getFencingToken()), value.getWorkerId(), now,
                        Json.write(value.getResult()), null, null, true, null);
            }
            case TASK_FAILED -> {
                TaskFailed value = (TaskFailed) request.getPayload();
                yield TaskEvent.report(TaskEvent.Type.FAILED, value.getTaskId(), value.getJobId(),
                        value.getExecutionId(), value.getAttemptNo(), Long.parseLong(value.getFencingToken()), value.getWorkerId(), now,
                        null, value.getErrorMessage(), value.getErrorStackTrace(), value.isExecutionStopped(), null);
            }
            case TASK_STOPPED -> {
                TaskStopped value = (TaskStopped) request.getPayload();
                yield TaskEvent.report(TaskEvent.Type.STOPPED, value.getTaskId(), value.getJobId(),
                        value.getExecutionId(), value.getAttemptNo(), Long.parseLong(value.getFencingToken()), value.getWorkerId(), now,
                        null, null, null, true, value.getReason().name());
            }
            default -> throw new IllegalArgumentException("Unsupported task report");
        };
    }

    /** Startup recovery uses the same event gate before RPC is opened; it never replays work. */
    public void recoverUnconfirmedTasks(Instant now) {
        for (var candidate : store.activeTaskCandidates()) {
            TaskData task = candidate.getTask();
            store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.RESTART_UNKNOWN, task, task.getWorkerId(), now,
                    "Broker restarted; previous execution outcome is unknown").withScope(candidate.getScope()));
        }
    }

    private void maintainSafely() {
        maintenanceThread = Thread.currentThread();
        try {
            maintain();
        } catch (RuntimeException failure) {
            System.getLogger(TaskService.class.getName()).log(System.Logger.Level.ERROR,
                    "Task maintenance scan failed", failure);
        }
    }

    private void logAdmissionMetrics() {
        if (!isActive()) {
            return;
        }
        Long count;
        try {
            count = store.delayedTaskCount();
        } catch (org.springframework.dao.DataAccessException unavailable) {
            count = null;
        }
        admissionMetrics.log(count);
    }

    private void maintain() {
        if (!store.hasMaintenanceWork() || !permitted.getAsBoolean()) {
            return;
        }
        Instant now = clock.instant();
        if (admissionEnabled) {
            scanForDispatch(now);
        } else {
            if (!workers.onlineWorkers().isEmpty()) {
                store.readyRuns(DISPATCH_SCAN_LIMIT).forEach(this::dispatch);
            }
            for (var retry : store.dueRetryTaskCandidates(now, DISPATCH_SCAN_LIMIT)) {
                enqueue(store.runForTask(retry.getTask().getId()), retry.getTask(), retry.getScope());
            }
        }
        for (var candidate : store.expiredTaskCandidates(now, 64)) {
            TaskData task = candidate.getTask();
            BucketWriteScope scope = candidate.getScope();
            boolean unassigned = task.getStatus().equals("READY") || task.getStatus().equals("RETRY_WAIT")
                    || task.getStatus().equals("DELAYED");
            TaskTransitionResult result = store.applyTaskEvent(TaskEvent.local(
                    unassigned ? TaskEvent.Type.EXPIRE_UNASSIGNED : TaskEvent.Type.REQUEST_TIMEOUT,
                    task, task.getWorkerId(), now, null).withScope(scope));
            TaskData cancellation = result.getTask();
            if (!result.isApplied() || cancellation == null || !"CANCEL_REQUESTED".equals(cancellation.getStatus())) {
                continue;
            }
            Connection connection = workers.boundConnection(cancellation.getWorkerId()).orElse(null);
            if (connection == null) {
                store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.CONNECTION_UNKNOWN, cancellation,
                        cancellation.getWorkerId(), now, "Worker disconnected after task timeout").withScope(scope));
                continue;
            }
            if (!store.isScopeCurrent(scope) || result.getAttempt() == null
                    || !Objects.equals(result.getAttempt().getAuthorizingBucketEpoch(), scope.getEpoch())) {
                continue;
            }
            CancelReason reason = cancellation.getStartedTime() == null ? CancelReason.QUEUE_TIMEOUT : CancelReason.TIMEOUT;
            CancelTask command = new CancelTask(cancellation.getJobId(), cancellation.getId(),
                    cancellation.getExecutionId(), cancellation.getCurrentAttemptNo(),
                    Long.toString(cancellation.getLastFencingToken()), reason);
            try {
                var pending = activity.begin(scope.getBucketId());
                try {
                    connection.request(MessageType.CANCEL_TASK, command, requestTimeout).whenComplete((reply, failure) -> {
                        try {
                            if (failure == null && !sameAttempt(command, (AttemptPayload) reply.getPayload())) {
                                System.getLogger(TaskService.class.getName()).log(System.Logger.Level.WARNING,
                                        "Cancel response identity mismatch: " + command.getTaskId());
                            }
                        } finally {
                            pending.close();
                        }
                    });
                } catch (RuntimeException failure) {
                    pending.close();
                    throw failure;
                }
            } catch (RuntimeException ignored) {
                // No ACK or network failure proves business exit; wait for STOPPED or confirmation timeout.
            }
        }
        for (var candidate : store.expiredCancellationCandidates(now, stopConfirmationTimeout.toMillis(), 64)) {
            TaskData task = candidate.getTask();
            store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.STOP_UNKNOWN, task, task.getWorkerId(), now,
                    "Worker did not confirm task stop").withScope(candidate.getScope()));
        }
        for (var candidate : store.activeTaskCandidates()) {
            TaskData task = candidate.getTask();
            if (workers.boundConnection(task.getWorkerId()).isEmpty()) {
                store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.CONNECTION_UNKNOWN, task, task.getWorkerId(), now,
                        "Worker disconnected; execution outcome is unknown").withScope(candidate.getScope()));
            }
        }
    }

    private void scanForDispatch(Instant now) {
        if (retryPageFirst) {
            scanRetryPage(now);
            scanReadyPage(now);
        } else {
            scanReadyPage(now);
            scanRetryPage(now);
        }
        retryPageFirst = !retryPageFirst;
    }

    private void scanReadyPage(Instant now) {
        int limit = dispatchPageLimit();
        if (limit > 0 && !workers.onlineWorkers().isEmpty()) {
            var page = store.readyTaskCandidates(now, readyCursor == null ? null : readyCursor.getId(), limit);
            readyCursor = enqueuePage(page, readyCursor, limit);
        }
    }

    private void scanRetryPage(Instant now) {
        int limit = dispatchPageLimit();
        if (limit > 0) {
            if (retryCursor == null) {
                retryDueThrough = now;
            }
            var page = store.dueRetryTaskCandidates(now, retryDueThrough,
                    retryCursor == null ? null : retryCursor.getNextRetryAt(),
                    retryCursor == null ? null : retryCursor.getId(), limit);
            retryCursor = enqueuePage(page, retryCursor, limit);
        }
    }

    private int dispatchPageLimit() {
        return Math.min(DISPATCH_SCAN_LIMIT, dispatcher.getQueue().remainingCapacity());
    }

    private TaskData enqueuePage(List<ScopedTaskCandidate> page, TaskData cursor, int limit) {
        for (var candidate : page) {
            if (dispatchPageLimit() == 0) {
                return cursor;
            }
            cursor = candidate.getTask();
            enqueue(null, cursor, candidate.getScope());
        }
        return page.size() < limit ? null : cursor;
    }

    private boolean sameAttempt(AttemptPayload expected, AttemptPayload actual) {
        return expected.getTaskId().equals(actual.getTaskId())
                && expected.getExecutionId().equals(actual.getExecutionId())
                && expected.getAttemptNo() == actual.getAttemptNo()
                && Objects.equals(expected.getFencingToken(), actual.getFencingToken());
    }

    private final class Dispatch implements Runnable {
        private final RunData run;
        private final TaskData task;
        private final BucketWriteScope scope;
        private final BucketActivity.Activity pending;

        private Dispatch(RunData run, TaskData task, BucketWriteScope scope) {
            this.run = run;
            this.task = task;
            this.scope = scope;
            pending = activity.begin(scope.getBucketId());
        }

        private void finished() {
            queuedTasks.remove(task.getId());
            pending.close();
        }

        @Override
        public void run() {
            TaskData assigned = null;
            boolean sendInvoked = false;
            AdaptiveLoad load = null;
            try {
                if (!permitted.getAsBoolean() || !store.isScopeCurrent(scope)) {
                    return;
                }
                RunData dispatchRun = run == null ? store.runForTask(task.getId()) : run;
                ExecutorConfiguration config = Json.read(dispatchRun.getConfiguration(), ExecutorConfiguration.class);
                if (dispatchRun.getWorkflowId() != null) {
                    var job = dispatchRun.getJobs().stream().filter(value -> value.getId().equals(task.getJobId()))
                            .findFirst().orElseThrow();
                    config = Json.read(job.getConfiguration(), ExecutorConfiguration.class);
                }
                String workerId = task.getTargetWorkerId();
                Connection connection;
                if (admissionEnabled) {
                    var decision = selection.selectForDispatch(config, workerId, telemetry.experiment(),
                            dispatchRun.getId());
                    if (decision.getOutcome() == WorkerSelectionService.Outcome.NO_ELIGIBLE_WORKER) {
                        routingFailed("No eligible Worker");
                        return;
                    }
                    if (decision.getOutcome() == WorkerSelectionService.Outcome.DELAY) {
                        DelayReason reason = switch (decision.getDelayReason()) {
                            case TEMPORARILY_OVERLOADED -> DelayReason.TEMPORARILY_OVERLOADED;
                            case CAPACITY_SNAPSHOT_UNAVAILABLE -> DelayReason.CAPACITY_SNAPSHOT_UNAVAILABLE;
                        };
                        defer(task, scope, reason);
                        return;
                    }
                    if (decision.getOutcome() != WorkerSelectionService.Outcome.ADMIT) {
                        return;
                    }
                    var selectedWorker = decision.getWorker();
                    boolean adaptive = workerId == null
                            && DispatchOptions.ADAPTIVE.equals(config.getDispatch().getLoadBalanceType());
                    if (adaptive) {
                        if (!prefetchEnabled) {
                            load = selectedWorker.adaptiveLoad();
                            load.begin();
                        }
                        telemetry.increment(Count.ADAPTIVE_SELECTION_COUNT);
                    }
                    workerId = selectedWorker.getRegistration().getWorkerId();
                    connection = selection.connectionForAdmission(selectedWorker).orElse(null);
                    if (connection == null) {
                        defer(task, scope, DelayReason.CAPACITY_SNAPSHOT_UNAVAILABLE);
                        return;
                    }
                    if (prefetchEnabled) {
                        // The live registration check already reserved exactly one slot.
                        load = selectedWorker.adaptiveLoad();
                    }
                } else {
                    WorkerRegistry.RegisteredWorker selectedWorker = null;
                    if (workerId == null) {
                        var selected = selection.select(config);
                        if (selected.isEmpty()) {
                            routingFailed("No eligible Worker");
                            return;
                        }
                        selectedWorker = selected.get();
                        if (DispatchOptions.ADAPTIVE.equals(config.getDispatch().getLoadBalanceType())) {
                            load = selectedWorker.adaptiveLoad();
                            load.begin();
                            telemetry.increment(Count.ADAPTIVE_SELECTION_COUNT);
                        }
                        workerId = selectedWorker.getRegistration().getWorkerId();
                    }
                    connection = selectedWorker != null
                            && DispatchOptions.ADAPTIVE.equals(config.getDispatch().getLoadBalanceType())
                            ? workers.connectionFor(selectedWorker).orElse(null)
                            : workers.connection(workerId).orElse(null);
                    if (connection == null) {
                        routingFailed("Selected Worker disconnected before dispatch");
                        return;
                    }
                }
                TaskTransitionResult prepared = store.applyTaskEvent(
                        TaskEvent.local("RETRY_WAIT".equals(task.getStatus()) ? TaskEvent.Type.PREPARE_RETRY
                                : TaskEvent.Type.PREPARE_DISPATCH, task, workerId, clock.instant(), null).withScope(scope));
                if (!prepared.isApplied() || prepared.getTask() == null
                        || !"DISPATCHING".equals(prepared.getTask().getStatus())) {
                    return;
                }
                assigned = prepared.getTask();
                if (admissionEnabled) {
                    admissionMetrics.attemptAdmitted();
                }
                if (!permitted.getAsBoolean() || !store.isScopeCurrent(scope)) {
                    store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DISPATCH_UNKNOWN, assigned, workerId,
                            clock.instant(), "Broker identity unavailable before send").withScope(scope));
                    return;
                }
                long timeoutMillis = assigned.getTimeoutAt() == null ? Long.MAX_VALUE
                        : Math.max(1, Duration.between(clock.instant(), assigned.getTimeoutAt()).toMillis());
                var attempt = prepared.getAttempt();
                DispatchTask payload = new DispatchTask(assigned.getJobId(), assigned.getId(),
                        assigned.getExecutionId(), assigned.getCurrentAttemptNo(), config.getExecutorName(),
                        config.getParameters(), timeoutMillis, dispatchRun.getId(), attempt.getFencingToken().toString(),
                        Duration.between(attempt.getDispatchedTime(), attempt.getLeaseExpireAt()).toMillis(),
                        attempt.getLeaseExpireAt());
                // Once this boundary is crossed, an exception is not proof that nothing was sent.
                if (load != null) {
                    load.sending(payload.getTaskId(), payload.getFencingToken());
                }
                sendInvoked = true;
                long sent = telemetry.enabled() ? System.nanoTime() : 0;
                var request = connection.request(MessageType.DISPATCH_TASK, payload, requestTimeout);
                if (telemetry != Telemetry.OFF) {
                    store.observations().dispatch(dispatchRun.getId(), assigned, scope, sent);
                }
                DispatchAck response;
                try {
                    response = (DispatchAck) request.get(requestTimeout.toMillis() + 1000, TimeUnit.MILLISECONDS)
                            .getPayload();
                } finally {
                    request.cancel(false);
                }
                if (!sameAttempt(payload, response)) {
                    store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DISPATCH_UNKNOWN, assigned, workerId,
                            clock.instant(), "Dispatch response identity mismatch").withScope(scope));
                    return;
                }
                if (!response.isAccepted() && load != null) {
                    load.finish(payload.getTaskId(), payload.getFencingToken());
                }
                if (response.isAccepted() && telemetry.enabled()) {
                    telemetry.record(Latency.DISPATCH, System.nanoTime() - sent);
                    telemetry.increment(Count.ATTEMPT_DISPATCHED);
                }
                if (response.getRejectionCode() == DispatchAck.RejectionCode.QUEUE_FULL_BEFORE_START) {
                    boolean current = admissionEnabled
                            ? workers.recordCapacityRejection(connection, workerId, delaySettings.minimumDelayNanos())
                            : workers.isBound(connection, workerId);
                    if (current) {
                        admissionMetrics.workerCapacityRejected();
                    }
                    if (admissionEnabled) {
                        if (current) {
                            admissionMetrics.capacityTransition(store.applyTaskEvent(
                                    TaskEvent.workerCapacityRejected(assigned, capacityDelay(assigned)).withScope(scope)));
                        } else {
                            store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.DISPATCH_UNKNOWN, assigned, workerId,
                                    clock.instant(), "Queue rejection from a superseded binding").withScope(scope));
                        }
                        return;
                    }
                }
                store.applyTaskEvent(TaskEvent.local(response.isAccepted() ? TaskEvent.Type.DISPATCH_ACK
                                : TaskEvent.Type.DISPATCH_REJECTED, assigned, workerId, clock.instant(),
                        response.isAccepted() ? null : "Worker rejected: " + response.getMessage()).withScope(scope));
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                try {
                    TaskEvent.Type failureType = assigned == null ? TaskEvent.Type.ROUTING_FAILED
                            : sendInvoked ? TaskEvent.Type.DISPATCH_UNKNOWN : TaskEvent.Type.DISPATCH_NOT_SENT;
                    store.applyTaskEvent(TaskEvent.local(failureType, assigned == null ? task : assigned,
                            assigned == null ? null : assigned.getWorkerId(), clock.instant(),
                            "Dispatch result: " + failure.getClass().getSimpleName()).withScope(scope));
                } catch (RuntimeException persistenceFailure) {
                    failure.addSuppressed(persistenceFailure);
                }
                System.getLogger(TaskService.class.getName()).log(System.Logger.Level.WARNING,
                        "Task dispatch did not complete: " + task.getId(), failure);
            } finally {
                if (load != null && !sendInvoked) {
                    load.abort();
                }
                finished();
            }
        }

        private void routingFailed(String reason) {
            store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.ROUTING_FAILED, task, null,
                    clock.instant(), reason).withScope(scope));
        }
    }

    @Override
    public void close() {
        if (Thread.currentThread() == maintenanceThread) {
            throw new IllegalStateException("Task service close must run outside maintenance");
        }
        maintenance.shutdownNow();
        RuntimeException maintenanceFailure = null;
        try {
            delayScanner.close();
        } catch (RuntimeException failure) {
            maintenanceFailure = failure;
        }
        try {
            ExecutorShutdown.awaitTermination(maintenance, Duration.ofSeconds(15));
        } catch (RuntimeException failure) {
            if (maintenanceFailure == null) {
                maintenanceFailure = failure;
            } else {
                maintenanceFailure.addSuppressed(failure);
            }
        }
        dispatcher.shutdown();
        boolean terminated = false;
        try {
            terminated = dispatcher.awaitTermination(requestTimeout.toMillis() + 2000, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        if (!terminated) {
            for (Runnable queued : dispatcher.shutdownNow()) {
                Dispatch dispatch = (Dispatch) queued;
                dispatch.finished();
            }
            try {
                ExecutorShutdown.awaitTermination(dispatcher, Duration.ofSeconds(15));
            } catch (RuntimeException failure) {
                if (maintenanceFailure == null) {
                    maintenanceFailure = failure;
                } else {
                    maintenanceFailure.addSuppressed(failure);
                }
            }
        }
        if (maintenanceFailure != null) {
            throw maintenanceFailure;
        }
    }
}
