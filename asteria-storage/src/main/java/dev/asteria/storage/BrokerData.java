package dev.asteria.storage;

/** Persisted cluster management view. */
public final class BrokerData {
    private final String id;
    private final String httpAddress;
    private final String status;
    private final java.time.Instant heartbeatAt;
    private final String instanceId;
    private final boolean failoverReady;

    public BrokerData(String id, String httpAddress, String status, java.time.Instant heartbeatAt) {
        this(id, httpAddress, status, heartbeatAt, null);
    }

    public BrokerData(String id, String httpAddress, String status, java.time.Instant heartbeatAt, String instanceId) {
        this(id, httpAddress, status, heartbeatAt, instanceId, false);
    }

    public BrokerData(String id, String httpAddress, String status, java.time.Instant heartbeatAt,
                      String instanceId, boolean failoverReady) {
        this.id = id;
        this.httpAddress = httpAddress;
        this.status = status;
        this.heartbeatAt = heartbeatAt;
        this.instanceId = instanceId;
        this.failoverReady = failoverReady;
    }

    public String getId() {
        return id;
    }

    public String getHttpAddress() {
        return httpAddress;
    }

    public String getStatus() {
        return status;
    }

    public java.time.Instant getHeartbeatAt() {
        return heartbeatAt;
    }

    public String getInstanceId() {
        return instanceId;
    }

    public boolean isFailoverReady() {
        return failoverReady;
    }
}
