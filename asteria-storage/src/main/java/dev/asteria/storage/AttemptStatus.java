package dev.asteria.storage;

/** UNKNOWN is unresolved; LOST is revoked ownership, not proof that business code stopped. */
public enum AttemptStatus {
    DISPATCHING,
    DISPATCHED,
    RUNNING,
    CANCEL_REQUESTED,
    UNKNOWN,
    SUCCESS,
    FAILED,
    TIMED_OUT,
    LOST;

    public boolean isTerminal() {
        return this == SUCCESS || this == FAILED || this == TIMED_OUT || this == LOST;
    }
}
