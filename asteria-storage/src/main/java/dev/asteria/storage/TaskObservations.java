package dev.asteria.storage;

import dev.asteria.common.metrics.Telemetry;
import dev.asteria.common.metrics.Telemetry.Count;
import dev.asteria.common.metrics.Telemetry.Latency;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Lifecycle counters depend on persisted transitions, never on the timing cache. */
public final class TaskObservations {
    private static final int LIMIT = 65_536;
    private static final long TTL = Duration.ofMinutes(30).toNanos();
    private final Telemetry telemetry;
    private final Map<String, Origin> origins;

    TaskObservations(Telemetry telemetry) {
        this.telemetry = telemetry;
        origins = telemetry.enabled() ? new LinkedHashMap<>() : null;
    }

    public Telemetry telemetry() {
        return telemetry;
    }

    private static final class Origin {
        final long accepted = System.nanoTime();
        final long offset;

        Origin(Long scheduledMillis) {
            offset = scheduledMillis == null ? 0 :
                    Duration.between(Instant.ofEpochMilli(scheduledMillis), Instant.now()).toNanos();
        }
    }

    void accepted(RunData run, Long scheduledMillis) {
        if (origins == null || run.getStatus().equals("FAILED") || run.getStatus().equals("SUCCESS")) {
            return;
        }
        CommittedObservation.register(() -> {
            Origin origin = new Origin(scheduledMillis);
            synchronized (origins) {
                if (origins.size() >= LIMIT) {
                    origins.remove(origins.keySet().iterator().next());
                    telemetry.increment(Count.TIMING_ORIGIN_EVICTED);
                }
                origins.put(run.getId(), origin);
            }
            if (telemetry.experiment() != null) {
                telemetry.experiment().emit("accepted", origin.accepted, run.getId(), run.getBucketId(), origin.offset);
            }
        });
    }

    private void elapsed(String runId, Latency metric, long end) {
        Origin origin;
        synchronized (origins) {
            origin = origins.get(runId);
            if (origin != null && end - origin.accepted > TTL) {
                origins.remove(runId);
                origin = null;
                telemetry.increment(Count.TIMING_ORIGIN_EVICTED);
            }
        }
        if (origin == null) {
            telemetry.increment(Count.TIMING_ORIGIN_MISSING);
        } else {
            telemetry.record(metric, end - origin.accepted + origin.offset);
        }
    }

    public void dispatch(String runId, TaskData task, BucketWriteScope scope, long sent) {
        if (task.getCurrentAttemptNo() == 1 && origins != null) {
            elapsed(runId, Latency.SCHEDULE, sent);
            if (telemetry.experiment() != null) {
                telemetry.experiment().emit("first", sent, runId, task.getExecutionId());
            }
        }
        if (telemetry.sampled(task.getExecutionId())) {
            trace("dispatch_requested", runId, task, scope);
        }
    }

    void created(String runId, String jobId, String taskId, String executionId) {
        if (telemetry != Telemetry.OFF) {
            CommittedObservation.register(() -> {
                telemetry.increment(Count.TASK_CREATED);
                if (telemetry.sampled(executionId)) {
                    telemetry.event("task_created", "executionId", executionId, "taskId", taskId,
                            "jobId", jobId, "runId", runId);
                }
            });
        }
    }

    void changed(String runId, TaskEvent event, TaskAttempt previous, TaskTransitionResult result,
                 boolean manual, boolean terminal, Instant finished) {
        if (telemetry == Telemetry.OFF) {
            return;
        }
        CommittedObservation.register(() -> {
            long committed = System.nanoTime();
            TaskData task = result.getTask();
            TaskAttempt next = result.getAttempt();
            boolean sampled = telemetry.sampled(task.getExecutionId());
            if (event.getType() == TaskEvent.Type.MANUAL_RETRY) {
                telemetry.increment(Count.TASK_MANUAL_RETRY);
            }
            if (next != null && next != previous) {
                switch (next.getStatus()) {
                    case RUNNING -> telemetry.increment(Count.ATTEMPT_STARTED);
                    case FAILED -> telemetry.increment(Count.ATTEMPT_FAILED);
                    case LOST -> {
                        telemetry.increment(Count.ATTEMPT_LOST);
                        if (telemetry.logging()) {
                            telemetry.event("execution_lease_expired", "runId", runId,
                                    "executionId", task.getExecutionId(), "taskId", task.getId(),
                                    "attemptNo", task.getCurrentAttemptNo(), "workerId", previous.getWorkerId(),
                                    "expiredAt", previous.getLeaseExpireAt(), "bucketId", event.getScope().getBucketId(),
                                    "bucketEpoch", event.getScope().getEpoch());
                        }
                        trace("attempt_lost", runId, task, event.getScope());
                    }
                    case DISPATCHING -> {
                        if (previous != null && previous.getStatus() == AttemptStatus.LOST && !manual) {
                            telemetry.increment(Count.ATTEMPT_RECOVERED);
                            trace("attempt_recovered", runId, task, event.getScope());
                        }
                    }
                    default -> { }
                }
            }
            if (finished != null && telemetry.enabled()) {
                telemetry.completion(finished, Instant.now());
            }
            switch (event.getType()) {
                case STARTED, SUCCESS, FAILED, STOPPED -> {
                    if (sampled || event.getType() == TaskEvent.Type.FAILED || event.getType() == TaskEvent.Type.STOPPED) {
                        trace("callback_applied", runId, task, event.getScope());
                    }
                }
                default -> { }
            }
            if ("DELAYED".equals(task.getStatus())) {
                trace("admission_delayed", runId, task, event.getScope());
            } else if (terminal && task.getRejectionReason() != null) {
                trace("admission_rejected", runId, task, event.getScope());
            }
            if (terminal) {
                boolean success = "SUCCESS".equals(task.getStatus());
                if (manual) {
                    telemetry.increment(Count.TASK_MANUAL_COMPLETED);
                } else {
                    telemetry.increment(Count.TASK_COMPLETED);
                    if (telemetry.experiment() != null) {
                        telemetry.experiment().emit("terminal", committed, runId, task.getExecutionId(),
                                task.getStatus(), task.getRejectionReason());
                    }
                    telemetry.increment(success ? Count.TASK_SUCCESS : Count.TASK_FAILED);
                    if ("DEAD".equals(task.getStatus())) {
                        telemetry.increment(Count.TASK_DEAD);
                    }
                    if (origins != null) {
                        elapsed(runId, Latency.E2E, committed);
                    }
                }
                if (sampled || !success) {
                    trace("task_terminal", runId, task, event.getScope());
                }
            }
        });
    }

    void aggregate(String event, String runId, TaskData task, String status, boolean runFinished) {
        if (telemetry == Telemetry.OFF) {
            return;
        }
        boolean log = telemetry.sampled(task.getExecutionId()) || telemetry.logging() && "FAILED".equals(status);
        if (log || runFinished && origins != null) {
            CommittedObservation.register(() -> {
                if (runFinished && origins != null) {
                    synchronized (origins) {
                        origins.remove(runId);
                    }
                }
                if (log) {
                    telemetry.event(event, "runId", runId, "jobId", task.getJobId(),
                            "taskId", task.getId(), "executionId", task.getExecutionId(), "status", status);
                }
            });
        }
    }

    private void trace(String event, String runId, TaskData task, BucketWriteScope scope) {
        if (telemetry.logging()) {
            telemetry.event(event, "runId", runId, "jobId", task.getJobId(), "taskId", task.getId(),
                    "executionId", task.getExecutionId(), "attemptNo", task.getCurrentAttemptNo(),
                    "workerId", task.getWorkerId(), "bucketId", scope.getBucketId(),
                    "bucketEpoch", scope.getEpoch(), "status", task.getStatus(),
                    "delayReason", task.getDelayReason(), "rejectionReason", task.getRejectionReason());
        }
    }
}
