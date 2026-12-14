package dev.asteria.storage;

/** Capacity observation that deferred a logical Task before business execution. */
public enum DelayReason {
    TEMPORARILY_OVERLOADED,
    CAPACITY_SNAPSHOT_UNAVAILABLE,
    BROKER_DISPATCH_QUEUE_FULL,
    WORKER_QUEUE_FULL
}
