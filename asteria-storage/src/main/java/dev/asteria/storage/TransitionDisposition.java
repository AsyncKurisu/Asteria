package dev.asteria.storage;

/** Only APPLIED permits aggregation and subsequent dispatch. */
public enum TransitionDisposition {
    APPLIED,
    DUPLICATE,
    REJECTED
}
