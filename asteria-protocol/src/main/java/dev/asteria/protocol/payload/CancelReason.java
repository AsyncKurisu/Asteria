package dev.asteria.protocol.payload;

/** Why the Broker requests cooperative cancellation. */
public enum CancelReason {
    USER,
    TIMEOUT,
    QUEUE_TIMEOUT
}
