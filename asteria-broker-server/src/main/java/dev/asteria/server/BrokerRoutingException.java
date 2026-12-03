package dev.asteria.server;

/** A self-only operation was sent to a different Broker. */
public final class BrokerRoutingException extends RuntimeException {
    private final String brokerId;
    private final String httpAddress;

    public BrokerRoutingException(String brokerId, String httpAddress) {
        super("Send the retirement request to the specified Broker");
        this.brokerId = brokerId;
        this.httpAddress = httpAddress;
    }

    public String getBrokerId() { return brokerId; }

    public String getHttpAddress() { return httpAddress; }
}
