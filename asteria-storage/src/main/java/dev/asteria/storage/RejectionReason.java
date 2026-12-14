package dev.asteria.storage;

/** Terminal Task rejection before a new physical execution could be admitted. */
public enum RejectionReason {
    DELAYED_BACKLOG_FULL,
    CAPACITY_DELAY_LIMIT_EXHAUSTED,
    WORKER_QUEUE_FULL
}
