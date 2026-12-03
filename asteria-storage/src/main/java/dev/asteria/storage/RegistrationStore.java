package dev.asteria.storage;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Storage operations consumed by the Broker registration lifecycle. */
public interface RegistrationStore {
    String register(String brokerId, WorkerRegistration worker, Instant receivedAt);

    void heartbeat(String brokerId, String workerId, int active, int queued, int available, Instant receivedAt);

    void offline(String brokerId, String workerId, Instant receivedAt);

    void offlineBroker(String brokerId, Instant receivedAt);

    /** Read current administrative availability for precisely the requested Worker IDs. */
    Map<String, Boolean> enabledWorkers(List<String> workerIds);

    /** Changes eligibility for future dispatches without changing registration or presence. */
    void setEnabled(String workerId, boolean enabled);
}
