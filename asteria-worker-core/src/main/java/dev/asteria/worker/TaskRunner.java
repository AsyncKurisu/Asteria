package dev.asteria.worker;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.protocol.payload.*;
import dev.asteria.remote.Connection;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Duration;
import dev.asteria.common.metrics.Telemetry;
import dev.asteria.common.metrics.Telemetry.Latency;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Executes accepted tasks and reports cancellation only after queued removal or business exit. */
final class TaskRunner implements AutoCloseable {
    private final WorkerContext context;
    private final String workerId;
    private final Duration requestTimeout;
    private final int reportMaxAttempts;
    private final Duration reportRetryInterval;
    private final double leaseRenewRatio;
    private final Telemetry telemetry;
    private final WorkerExecutionMetrics metrics;
    private final ConcurrentHashMap<String, TaskExecution> executions = new ConcurrentHashMap<>();
    private final ScheduledThreadPoolExecutor reportRetries = new ScheduledThreadPoolExecutor(
            1, new NamedThreads("worker-report-retry"));
    private final ScheduledThreadPoolExecutor leaseRenewals = new ScheduledThreadPoolExecutor(
            1, new NamedThreads("worker-lease-renewal"));
    private volatile boolean closed;

    TaskRunner(WorkerContext context, String workerId, Duration requestTimeout,
               int reportMaxAttempts, Duration reportRetryInterval) {
        this(context, workerId, requestTimeout, reportMaxAttempts, reportRetryInterval, 1.0 / 3.0);
    }

    TaskRunner(WorkerContext context, String workerId, Duration requestTimeout,
               int reportMaxAttempts, Duration reportRetryInterval, double leaseRenewRatio) {
        this(context, workerId, requestTimeout, reportMaxAttempts, reportRetryInterval, leaseRenewRatio,
                new WorkerExecutionMetrics());
    }

    TaskRunner(WorkerContext context, String workerId, Duration requestTimeout,
               int reportMaxAttempts, Duration reportRetryInterval, double leaseRenewRatio,
               WorkerExecutionMetrics metrics) {
        this.context = Objects.requireNonNull(context);
        this.workerId = Objects.requireNonNull(workerId);
        this.requestTimeout = Objects.requireNonNull(requestTimeout);
        this.reportMaxAttempts = reportMaxAttempts;
        this.reportRetryInterval = Objects.requireNonNull(reportRetryInterval);
        this.metrics = Objects.requireNonNull(metrics);
        this.telemetry = context.telemetry;
        if (!Double.isFinite(leaseRenewRatio) || leaseRenewRatio <= 0 || leaseRenewRatio >= 1) {
            throw new IllegalArgumentException("Lease renewal ratio must be finite and strictly between zero and one");
        }
        this.leaseRenewRatio = leaseRenewRatio;
        if (reportMaxAttempts < 1 || reportRetryInterval.isNegative()) {
            throw new IllegalArgumentException("Report attempts must be positive and interval nonnegative");
        }
        reportRetries.setRemoveOnCancelPolicy(true);
        leaseRenewals.setRemoveOnCancelPolicy(true);
    }

    JsonNode metricsSnapshot(long sequence) {
        return metrics.snapshot(sequence);
    }

    DispatchAck dispatch(Connection connection, DispatchTask task) {
        if (closed) {
            return refused(task, "Worker task runner is closed");
        }
        long renewalInterval = task.getLeaseDurationMillis() == null ? 0
                : Math.max(1, (long) Math.floor(task.getLeaseDurationMillis() * leaseRenewRatio));
        if (task.getLeaseDurationMillis() != null && renewalInterval >= task.getLeaseDurationMillis()) {
            return refused(task, "Lease renewal interval must be shorter than the lease duration");
        }
        TaskExecutor executor = context.getExecutors().find(task.getExecutorName()).orElse(null);
        if (executor == null) {
            return refused(task, "Unknown executor: " + task.getExecutorName());
        }
        TaskExecution execution = new TaskExecution(connection, task, executor, renewalInterval);
        TaskExecution admitted;
        try {
            admitted = executions.computeIfAbsent(attemptKey(task), ignored -> {
                if (closed) {
                    throw new RejectedExecutionException("Worker task runner is closed");
                }
                // Keep the mapping private until the bounded pool has accepted this execution.
                if (telemetry.logging()) {
                    execution.trace("worker_received", false);
                }
                execution.enqueued = telemetry.enabled() ? System.nanoTime() : 0;
                context.execute(execution);
                if (telemetry.experiment() != null && telemetry.experiment().routing()) {
                    telemetry.experiment().emit("depth", System.nanoTime(), task.getRunId(),
                            context.capacity().getQueuedCount());
                }
                if (telemetry.experiment() != null) {
                    telemetry.experiment().emit("worker", System.nanoTime(), task.getRunId(), task.getExecutionId(),
                            task.getTaskId(), task.getAttemptNo(), task.getFencingToken());
                }
                return execution;
            });
        } catch (WorkerContext.QueueFullException rejected) {
            if (telemetry.experiment() != null) {
                telemetry.experiment().emit("reject", System.nanoTime(), task.getRunId(), task.getExecutionId(),
                        task.getTaskId(), task.getAttemptNo(), task.getFencingToken());
            }
            execution.trace("worker_rejected", true);
            return new DispatchAck(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(),
                    false, rejected.getMessage(), DispatchAck.RejectionCode.QUEUE_FULL_BEFORE_START);
        } catch (RejectedExecutionException rejected) {
            return refused(task, "Worker execution pool is unavailable");
        }
        if (admitted == execution) {
            execution.afterSubmission();
        } else if (!admitted.task.getJobId().equals(task.getJobId())
                || admitted.connection != connection || !sameAttempt(admitted.task, task)) {
            return refused(task, "Attempt identity is already in use by another task");
        }
        return new DispatchAck(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(),
                true, null);
    }

    private static DispatchAck refused(DispatchTask task, String message) {
        return new DispatchAck(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(),
                false, message);
    }

    CancelResult cancel(Connection source, CancelTask request) {
        TaskExecution execution = executions.get(attemptKey(request));
        if (execution == null || execution.connection != source || !sameAttempt(execution.task, request)
                || !execution.task.getJobId().equals(request.getJobId())
                || !execution.task.getTaskId().equals(request.getTaskId())) {
            return new CancelResult(request.getTaskId(), request.getExecutionId(), request.getAttemptNo(), request.getFencingToken(),
                    CancelStatus.NOT_FOUND, "Task is not active on this Worker");
        }
        return execution.cancel(request.getReason());
    }

    void abandonConnection(Connection connection) {
        executions.values().stream().filter(execution -> execution.connection == connection)
                .forEach(TaskExecution::abandon);
    }

    private void reportFinal(Connection connection, MessageType type, AttemptPayload payload, int attempt) {
        reportFinal(connection, type, payload, attempt, 0);
    }

    private void reportFinal(Connection connection, MessageType type, AttemptPayload payload, int attempt,
                             long finishedNanos) {
        if (closed || !connection.isOpen()) {
            return;
        }
        try {
            long sent = telemetry.enabled() ? System.nanoTime() : 0;
            connection.request(type, payload, requestTimeout).whenComplete((reply, failure) -> {
                if (telemetry.enabled() && failure == null && reply != null
                        && reply.getPayload() instanceof ReportAck ack && sameAttempt(payload, ack)) {
                    long received = System.nanoTime();
                    telemetry.record(Latency.REPORT, received - sent);
                    if (finishedNanos != 0 && ack.isAccepted()) {
                        telemetry.record(Latency.ACK, received - finishedNanos);
                    }
                }
                boolean accepted = failure == null && reply != null
                        && reply.getPayload() instanceof ReportAck acknowledgement
                        && sameAttempt(payload, acknowledgement) && acknowledgement.isAccepted();
                boolean definitiveRejection = failure == null && reply != null
                        && reply.getPayload() instanceof ReportAck ack
                        && sameAttempt(payload, ack) && ack.getDisposition() == ReportDisposition.REJECTED
                        && ("STALE_ATTEMPT".equals(ack.getRejectionCode())
                            || "LEASE_EXPIRED".equals(ack.getRejectionCode())
                            || "BROKER_FENCED".equals(ack.getRejectionCode()));
                if (definitiveRejection) {
                    return;
                }
                if (!accepted && attempt < reportMaxAttempts && !closed) {
                    try {
                        reportRetries.schedule(() -> reportFinal(connection, type, payload, attempt + 1, finishedNanos),
                                reportRetryInterval.toMillis(), TimeUnit.MILLISECONDS);
                    } catch (RejectedExecutionException ignored) {
                        // Worker shutdown drops its in-memory report retry.
                    }
                } else if (!accepted) {
                    System.getLogger(TaskRunner.class.getName()).log(System.Logger.Level.WARNING,
                            "Task completion report exhausted retries: " + payload.getClass().getSimpleName());
                }
            });
        } catch (RuntimeException failure) {
            if (attempt < reportMaxAttempts && !closed) {
                reportRetries.schedule(() -> reportFinal(connection, type, payload, attempt + 1, finishedNanos),
                        reportRetryInterval.toMillis(), TimeUnit.MILLISECONDS);
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        reportRetries.shutdownNow();
        leaseRenewals.shutdownNow();
        executions.values().forEach(TaskExecution::interruptForShutdown);
        executions.clear();
    }

    private final class TaskExecution implements Runnable {
        private final Connection connection;
        private final DispatchTask task;
        private final TaskExecutor executor;
        private ExecutionState state = ExecutionState.QUEUED;
        private CancelReason cancelReason;
        private Thread thread;
        private final long renewalInterval;
        private ScheduledFuture<?> renewalTask;
        private long enqueued;
        private boolean renewalPending;

        private void trace(String event, boolean exceptional) {
            if (telemetry.logging() && (exceptional || telemetry.sampled(task.getExecutionId()))) {
                telemetry.event(event, "executionId", task.getExecutionId(), "attemptNo", task.getAttemptNo(),
                        "runId", task.getRunId(), "taskId", task.getTaskId(), "workerId", workerId);
            }
        }

        private boolean renewalStopped;
        private boolean abandoned;
        private boolean brokerFenced;
        private long renewSeq = 1;

        private TaskExecution(Connection connection, DispatchTask task, TaskExecutor executor, long renewalInterval) {
            this.connection = connection;
            this.task = task;
            this.executor = executor;
            this.renewalInterval = renewalInterval;
        }

        @Override
        public void run() {
            if (telemetry.enabled()) {
                long dequeued = System.nanoTime();
                telemetry.record(Latency.QUEUE, dequeued - enqueued);
                if (telemetry.experiment() != null && telemetry.experiment().routing()) {
                    telemetry.experiment().emit("queue", dequeued, task.getRunId(), task.getExecutionId(),
                            task.getAttemptNo(), dequeued - enqueued);
                }
            }
            synchronized (this) {
                if (state != ExecutionState.QUEUED) {
                    return;
                }
                if (abandoned || closed || !connection.isOpen()) {
                    finishAbandonedLocked();
                    return;
                }
                state = ExecutionState.STARTING;
                thread = Thread.currentThread();
            }
            executeBusiness();
        }

        private void executeBusiness() {
            ReportAck acknowledgement;
            try {
                long sent = telemetry.enabled() ? System.nanoTime() : 0;
                acknowledgement = (ReportAck) connection.request(MessageType.TASK_STARTED,
                        new TaskStarted(task.getJobId(), task.getTaskId(),
                                task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), workerId, Instant.now()), requestTimeout)
                        .get(requestTimeout.toMillis(), TimeUnit.MILLISECONDS).getPayload();
                if (telemetry.enabled() && sameAttempt(task, acknowledgement)) {
                    telemetry.record(Latency.STARTED, System.nanoTime() - sent);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                finishStoppedIfCancelled();
                return;
            } catch (Exception failure) {
                synchronized (this) {
                    state = ExecutionState.DONE;
                    stopRenewalLocked();
                }
                executions.remove(attemptKey(task), this);
                return;
            }
            if (!sameAttempt(task, acknowledgement)
                    || acknowledgement.getDisposition() != ReportDisposition.APPLIED) {
                synchronized (this) {
                    if (state == ExecutionState.CANCEL_REQUESTED) {
                        finishStoppedLocked(cancelReason == null ? CancelReason.TIMEOUT : cancelReason);
                        return;
                    }
                    state = ExecutionState.DONE;
                    stopRenewalLocked();
                }
                executions.remove(attemptKey(task), this);
                return;
            }

            synchronized (this) {
                if (abandoned || closed || !connection.isOpen()) {
                    finishAbandonedLocked();
                    return;
                }
                if (state == ExecutionState.CANCEL_REQUESTED) {
                    finishStoppedLocked(cancelReason);
                    return;
                }
                if (state != ExecutionState.STARTING) {
                    return;
                }
                state = ExecutionState.RUNNING;
                if (renewalInterval > 0 && !closed) {
                    try {
                        renewalTask = leaseRenewals.scheduleWithFixedDelay(this::renew,
                                renewalInterval, renewalInterval, TimeUnit.MILLISECONDS);
                    } catch (RejectedExecutionException shutdown) {
                        stopRenewalLocked();
                    }
                }
            }

            TaskContext taskContext = new TaskContext(task.getTaskId(), task.getJobId(),
                    task.getExecutionId(), task.getAttemptNo(), task.getParameters(), task.getRunId());
            AttemptPayload finalReport;
            MessageType finalType;
            long executionNanos = 0;
            long finishedNanos = 0;
            Instant finishedAt = null;
            trace("execution_started", false);
            try {
                long startedAt = metrics.nanoTime();
                try {
                    executor.execute(taskContext);
                } finally {
                    executionNanos = metrics.nanoTime() - startedAt;
                    if (telemetry.enabled()) {
                        finishedNanos = System.nanoTime();
                        finishedAt = Instant.now();
                        telemetry.record(Latency.EXECUTION, executionNanos);
                    }
                }
                finalType = MessageType.TASK_SUCCESS;
                finalReport = new TaskSuccess(task.getJobId(), task.getTaskId(),
                        task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), workerId,
                        finishedAt == null ? Instant.now() : finishedAt, taskContext.getResult());
                if (Json.writeBytes(finalReport).length > ProtocolMessage.MAX_PAYLOAD_BYTES) {
                    throw new IllegalArgumentException("Executor result exceeds the RPC payload limit");
                }
            } catch (Throwable failure) {
                StringWriter stack = new StringWriter();
                failure.printStackTrace(new PrintWriter(stack));
                String message = failure.getMessage();
                if (message == null || message.isBlank()) {
                    message = failure.getClass().getName();
                }
                finalType = MessageType.TASK_FAILED;
                finalReport = new TaskFailed(task.getJobId(), task.getTaskId(),
                        task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), workerId,
                        finishedAt == null ? Instant.now() : finishedAt, truncate(message, 4096), truncate(stack.toString(), 32768), true);
            }

            trace("execution_finished", finalType == MessageType.TASK_FAILED);
            synchronized (this) {
                if (abandoned) {
                    finishAbandonedLocked();
                    return;
                }
                if (state == ExecutionState.CANCEL_REQUESTED) {
                    finishStoppedLocked(cancelReason);
                    return;
                }
                if (!closed && connection.isOpen() && !brokerFenced) {
                    metrics.record(finalType == MessageType.TASK_FAILED, executionNanos);
                }
                state = ExecutionState.DONE;
                stopRenewalLocked();
            }
            executions.remove(attemptKey(task), this);
            reportFinal(connection, finalType, finalReport, 1, finishedNanos);
        }

        private synchronized void afterSubmission() {
            if (abandoned || closed || !connection.isOpen()) {
                abandon();
            }
        }

        private synchronized void abandon() {
            if (state == ExecutionState.DONE) {
                return;
            }
            boolean firstAbandonment = !abandoned;
            abandoned = true;
            stopRenewalLocked();
            if (state == ExecutionState.QUEUED && context.removeQueued(this)) {
                finishAbandonedLocked();
            } else if (firstAbandonment && thread != null && thread != Thread.currentThread()) {
                thread.interrupt();
            }
        }

        private void finishAbandonedLocked() {
            state = ExecutionState.DONE;
            stopRenewalLocked();
            executions.remove(attemptKey(task), this);
        }

        private synchronized CancelResult cancel(CancelReason reason) {
            if (abandoned) {
                return new CancelResult(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(),
                        CancelStatus.NOT_FOUND, "Task is no longer active");
            }
            if (state == ExecutionState.QUEUED && context.removeQueued(this)) {
                state = ExecutionState.DONE;
                stopRenewalLocked();
                executions.remove(attemptKey(task), this);
                reportFinal(connection, MessageType.TASK_STOPPED,
                        stoppedPayload(reason), 1);
                return new CancelResult(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(),
                        CancelStatus.ACCEPTED, "Queued task removed");
            }
            if (state == ExecutionState.STARTING || state == ExecutionState.RUNNING
                    || state == ExecutionState.CANCEL_REQUESTED) {
                cancelReason = reason;
                state = ExecutionState.CANCEL_REQUESTED;
                stopRenewalLocked();
                if (thread != null && thread != Thread.currentThread()) {
                    thread.interrupt();
                }
                return new CancelResult(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(),
                        CancelStatus.ACCEPTED, "Cancellation requested");
            }
            return new CancelResult(task.getTaskId(), task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(),
                    CancelStatus.NOT_FOUND, "Task is no longer active");
        }

        private void finishStoppedIfCancelled() {
            synchronized (this) {
                if (abandoned) {
                    finishAbandonedLocked();
                } else if (state == ExecutionState.CANCEL_REQUESTED) {
                    finishStoppedLocked(cancelReason);
                }
            }
        }

        private void finishStoppedLocked(CancelReason reason) {
            state = ExecutionState.DONE;
            stopRenewalLocked();
            executions.remove(attemptKey(task), this);
            reportFinal(connection, MessageType.TASK_STOPPED,
                    stoppedPayload(reason == null ? CancelReason.TIMEOUT : reason), 1);
        }

        private TaskStopped stoppedPayload(CancelReason reason) {
            return new TaskStopped(task.getJobId(), task.getTaskId(),
                    task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), workerId, Instant.now(), reason);
        }

        private synchronized void interruptForShutdown() {
            stopRenewalLocked();
            if (thread != null && state != ExecutionState.DONE) {
                thread.interrupt();
            }
        }

        /** Sending is serialized with local completion/cancellation; an existing request may still finish. */
        private synchronized void renew() {
            if (closed || renewalStopped || state != ExecutionState.RUNNING || renewalPending) {
                return;
            }
            if (!connection.isOpen()) {
                stopRenewalLocked();
                return;
            }
            long sequence = renewSeq;
            renewalPending = true;
            LeaseRenew request = new LeaseRenew(task.getJobId(), task.getTaskId(), workerId,
                    task.getExecutionId(), task.getAttemptNo(), task.getFencingToken(), sequence);
            try {
                connection.request(MessageType.LEASE_RENEW, request, requestTimeout)
                        .whenComplete((reply, failure) -> renewed(sequence, reply, failure));
            } catch (RuntimeException failure) {
                renewalPending = false;
                if (!connection.isOpen()) {
                    stopRenewalLocked();
                }
            }
        }

        private synchronized void renewed(long sequence, ProtocolMessage reply, Throwable failure) {
            renewalPending = false;
            if (closed || renewalStopped || state != ExecutionState.RUNNING) {
                return;
            }
            if (failure != null) {
                if (!connection.isOpen()) {
                    stopRenewalLocked();
                }
                return; // An open connection may retry the same sequence after an uncertain ACK.
            }
            if (reply != null && reply.getPayload() instanceof LeaseRenewAck ack
                    && sameAttempt(task, ack) && ack.getRenewSeq() == sequence
                    && ack.getDisposition() == ReportDisposition.REJECTED) {
                if ("STALE_ATTEMPT".equals(ack.getRejectionCode())
                        || "LEASE_EXPIRED".equals(ack.getRejectionCode())) {
                    abandon();
                } else {
                    brokerFenced = "BROKER_FENCED".equals(ack.getRejectionCode());
                    stopRenewalLocked();
                }
                return;
            }
            if (reply == null || !(reply.getPayload() instanceof LeaseRenewAck ack)
                    || !sameAttempt(task, ack) || !Objects.equals(task.getFencingToken(), ack.getFencingToken())
                    || ack.getRenewSeq() != sequence || ack.getDisposition() == ReportDisposition.REJECTED) {
                stopRenewalLocked();
                return;
            }
            try {
                renewSeq = Math.addExact(sequence, 1);
            } catch (ArithmeticException exhausted) {
                stopRenewalLocked();
            }
        }

        private void stopRenewalLocked() {
            renewalStopped = true;
            if (renewalTask != null) {
                renewalTask.cancel(false);
                renewalTask = null;
            }
        }
    }

    private enum ExecutionState {
        QUEUED,
        STARTING,
        RUNNING,
        CANCEL_REQUESTED,
        DONE
    }

    private static String attemptKey(AttemptPayload payload) {
        return payload.getExecutionId() + ":" + payload.getAttemptNo();
    }

    private static boolean sameAttempt(AttemptPayload expected, AttemptPayload actual) {
        return expected.getTaskId().equals(actual.getTaskId())
                && expected.getExecutionId().equals(actual.getExecutionId())
                && expected.getAttemptNo() == actual.getAttemptNo()
                && expected.getFencingToken().equals(actual.getFencingToken());
    }

    private static String truncate(String value, int limit) {
        return value.length() <= limit ? value : value.substring(0, limit);
    }
}
