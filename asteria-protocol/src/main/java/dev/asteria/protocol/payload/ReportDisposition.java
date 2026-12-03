package dev.asteria.protocol.payload;

/** Result of applying an attempt lifecycle report at the Broker. */
public enum ReportDisposition {
    APPLIED,
    DUPLICATE,
    REJECTED
}
