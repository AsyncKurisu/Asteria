package dev.asteria.storage;

/** Outcome of one lifecycle event. Duplicate and rejected events do not write state. */
public final class TaskTransitionResult {
    private final TransitionDisposition disposition;
    private final TaskData task;
    private final String message;
    private final TaskAttempt attempt;
    private final String rejectionCode;

    TaskTransitionResult(TransitionDisposition disposition, TaskData task, TaskAttempt attempt, String message) {
        this(disposition, task, attempt, message, null);
    }

    TaskTransitionResult(TransitionDisposition disposition, TaskData task, TaskAttempt attempt,
                         String message, String rejectionCode) {
        this.disposition = disposition;
        this.task = task;
        this.attempt = attempt;
        this.message = message;
        this.rejectionCode = rejectionCode;
    }

    /** Local lifecycle rejection reason; never an authorization to retry or change state. */
    public String getRejectionCode() {
        return rejectionCode;
    }

    public TransitionDisposition getDisposition() {
        return disposition;
    }

    public boolean isApplied() {
        return disposition == TransitionDisposition.APPLIED;
    }

    public boolean isAccepted() {
        return disposition != TransitionDisposition.REJECTED;
    }

    public TaskData getTask() {
        return task;
    }

    public String getMessage() {
        return message;
    }

    /** Returns the transaction's Attempt snapshot, including persisted dispatch metadata. */
    public TaskAttempt getAttempt() {
        return attempt;
    }
}
