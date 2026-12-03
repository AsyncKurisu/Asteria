package dev.asteria.protocol.payload;

/** Cancellation request disposition. None of these values proves execution stopped. */
public enum CancelStatus {
    ACCEPTED,
    NOT_FOUND,
    REJECTED
}
