package dev.asteria.storage;

/** Signals that the current Broker no longer admits new root work. */
public final class BrokerRetiringException extends IllegalStateException {
    public BrokerRetiringException() {
        super("Broker is retiring and cannot accept new root work");
    }
}
