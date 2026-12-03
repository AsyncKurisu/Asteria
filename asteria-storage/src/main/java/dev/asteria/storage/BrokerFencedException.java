package dev.asteria.storage;

/** The captured Broker session or Bucket grant no longer authorizes the operation. */
public final class BrokerFencedException extends IllegalStateException {
    public BrokerFencedException(String message) {
        super(message);
    }
}
