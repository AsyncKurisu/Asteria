package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.Objects;

/** Current Worker pool snapshot; capacity may change before a dispatch arrives. */
public final class Heartbeat implements Payload {

    private final String workerId;

    private final int activeCount;

    private final int queuedCount;

    private final int availableQueueSlots;

    private final Instant reportedAt;

    private final JsonNode metrics;

    public Heartbeat(String workerId, int activeCount, int queuedCount, int availableQueueSlots,
                     Instant reportedAt) {
        this(workerId, activeCount, queuedCount, availableQueueSlots, reportedAt, null);
    }

    @JsonCreator
    public Heartbeat(
            @JsonProperty(value = "workerId") String workerId,
            @JsonProperty(value = "activeCount", required = true) int activeCount,
            @JsonProperty(value = "queuedCount", required = true) int queuedCount,
            @JsonProperty(value = "availableQueueSlots", required = true) int availableQueueSlots,
            @JsonProperty(value = "reportedAt") Instant reportedAt,
            @JsonProperty("metrics") JsonNode metrics) {
        Fields.text(workerId, "workerId");
        Fields.nonnegative(activeCount, "activeCount");
        Fields.nonnegative(queuedCount, "queuedCount");
        Fields.nonnegative(availableQueueSlots, "availableQueueSlots");
        Objects.requireNonNull(reportedAt, "reportedAt");
        this.workerId = workerId;
        this.activeCount = activeCount;
        this.queuedCount = queuedCount;
        this.availableQueueSlots = availableQueueSlots;
        this.reportedAt = reportedAt;
        this.metrics = metrics == null || metrics.isNull() ? null : metrics.deepCopy();
    }

    public String getWorkerId() {
        return workerId;
    }

    public int getActiveCount() {
        return activeCount;
    }

    public int getQueuedCount() {
        return queuedCount;
    }

    public int getAvailableQueueSlots() {
        return availableQueueSlots;
    }

    public Instant getReportedAt() {
        return reportedAt;
    }

    /** Optional extension validated independently from the heartbeat's identity and capacity. */
    public JsonNode getMetrics() {
        return metrics == null ? null : metrics.deepCopy();
    }
}
