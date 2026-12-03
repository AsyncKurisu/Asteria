package dev.asteria.storage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Baseline-test adapter only; race tests must retain their original TaskEvent identities explicitly. */
final class TaskEvents {
    private TaskEvents() {
    }

    static TaskData snapshot(JdbcTaskStore store, String taskId) {
        return store.runForTask(taskId).getJobs().stream().flatMap(job -> job.getTasks().stream())
                .filter(task -> taskId.equals(task.getId())).findFirst().orElseThrow();
    }

    static boolean assign(JdbcTaskStore store, String id, String worker, Instant now) {
        TaskData task = snapshot(store, id);
        return apply(store, TaskEvent.local("RETRY_WAIT".equals(task.getStatus())
                ? TaskEvent.Type.PREPARE_RETRY : TaskEvent.Type.PREPARE_DISPATCH,
                task, worker, now, null)).isApplied();
    }

    static void acknowledge(JdbcTaskStore store, String id, Instant now) {
        TaskData task = snapshot(store, id);
        local(store, TaskEvent.Type.DISPATCH_ACK, task, null, now);
    }

    static boolean started(JdbcTaskStore store, String id, String job, String worker, Instant now) {
        return apply(store, report(TaskEvent.Type.STARTED, snapshot(store, id), job, worker, now,
                null, null, null, false, null)).isAccepted();
    }

    static boolean finish(JdbcTaskStore store, String id, String job, String worker, boolean success,
                          String result, String error, String stack, Instant now) {
        return apply(store, report(success ? TaskEvent.Type.SUCCESS : TaskEvent.Type.FAILED,
                snapshot(store, id), job, worker, now, result, error, stack, !success, null)).isAccepted();
    }

    static void reject(JdbcTaskStore store, String id, String error, Instant now) {
        TaskData task = snapshot(store, id);
        if ("READY".equals(task.getStatus())) {
            local(store, TaskEvent.Type.ROUTING_FAILED, task, error, now);
        } else {
            local(store, TaskEvent.Type.DISPATCH_REJECTED, task, error, now);
        }
    }

    static TaskData requestCancellation(JdbcTaskStore store, String id, Instant now) {
        TaskData task = snapshot(store, id);
        TaskEvent.Type type = List.of("READY", "RETRY_WAIT").contains(task.getStatus())
                ? TaskEvent.Type.EXPIRE_UNASSIGNED : TaskEvent.Type.REQUEST_TIMEOUT;
        TaskTransitionResult result = local(store, type, task, null, now);
        return result.isApplied() && "CANCEL_REQUESTED".equals(result.getTask().getStatus())
                ? result.getTask() : null;
    }

    static boolean stopped(JdbcTaskStore store, String id, String job, String worker, Instant now) {
        return apply(store, report(TaskEvent.Type.STOPPED, snapshot(store, id), job, worker, now,
                null, null, null, true, "TIMEOUT")).isAccepted();
    }

    static void uncertain(JdbcTaskStore store, String id, String error, Instant now) {
        local(store, TaskEvent.Type.DISPATCH_UNKNOWN, snapshot(store, id), error, now);
    }

    static void disconnected(JdbcTaskStore store, String id, String error, Instant now) {
        local(store, TaskEvent.Type.CONNECTION_UNKNOWN, snapshot(store, id), error, now);
    }

    static void markCancellationUnknown(JdbcTaskStore store, String id, String error, Instant now) {
        local(store, TaskEvent.Type.STOP_UNKNOWN, snapshot(store, id), error, now);
    }

    static void expireBeforeExecution(JdbcTaskStore store, String id, Instant now) {
        local(store, TaskEvent.Type.EXPIRE_UNASSIGNED, snapshot(store, id), null, now);
    }

    static void recoverUnconfirmedTasks(JdbcTaskStore store, Instant now) {
        for (TaskData task : store.activeTasks()) {
            local(store, TaskEvent.Type.RESTART_UNKNOWN, task, "Broker restarted", now);
        }
    }

    static List<RunData> dueRetryRuns(JdbcTaskStore store, Instant now, int limit) {
        List<RunData> runs = new ArrayList<>();
        for (TaskData task : store.dueRetryTasks(now, limit)) {
            runs.add(store.runForTask(task.getId()));
        }
        return runs;
    }

    private static TaskTransitionResult local(JdbcTaskStore store, TaskEvent.Type type, TaskData task,
                                               String error, Instant now) {
        return apply(store, TaskEvent.local(type, task, task.getWorkerId(), now, error));
    }

    private static TaskTransitionResult apply(JdbcTaskStore store, TaskEvent event) {
        BucketWriteScope scope = store.runForTask(event.getTaskId()).getScope();
        return store.applyTaskEvent(scope == null ? event : event.withScope(scope));
    }

    private static TaskEvent report(TaskEvent.Type type, TaskData task, String job, String worker, Instant now,
                                     String result, String error, String stack, boolean stopped, String reason) {
        return TaskEvent.report(type, task.getId(), job, task.getExecutionId(), task.getCurrentAttemptNo(), Math.max(1, task.getLastFencingToken()),
                worker, now, result, error, stack, stopped, reason);
    }
}
