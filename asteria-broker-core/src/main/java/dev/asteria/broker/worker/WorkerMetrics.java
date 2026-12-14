package dev.asteria.broker.worker;

import com.fasterxml.jackson.databind.JsonNode;

/** Optional, broker-local metrics attached to a registered Worker's heartbeat. */
public final class WorkerMetrics {
    private final long sequence;
    private final long receivedAtNanos;
    private final int sampleCount;
    private final int failureCount;
    private final Double ewmaLatencyMillis;

    private WorkerMetrics(long sequence, long receivedAtNanos, int sampleCount, int failureCount,
                          Double ewmaLatencyMillis) {
        this.sequence = sequence;
        this.receivedAtNanos = receivedAtNanos;
        this.sampleCount = sampleCount;
        this.failureCount = failureCount;
        this.ewmaLatencyMillis = ewmaLatencyMillis;
    }

    static long sequenceOf(JsonNode value) {
        if (value == null || !value.isObject()) {
            return 0;
        }
        JsonNode sequence = value.path("sequence");
        return sequence.isIntegralNumber() && sequence.canConvertToLong() && sequence.longValue() > 0
                ? sequence.longValue() : 0;
    }

    /** Parses the optional extension independently of the heartbeat's capacity and liveness fields. */
    public static WorkerMetrics parse(JsonNode value, long receivedAtNanos) {
        long sequence = sequenceOf(value);
        if (sequence == 0) {
            return null;
        }
        JsonNode samples = value.path("sampleCount");
        JsonNode failures = value.path("failureCount");
        JsonNode latency = value.path("ewmaLatencyMillis");
        if (!samples.isIntegralNumber() || !samples.canConvertToInt() || samples.intValue() < 0
                || samples.intValue() > 64 || !failures.isIntegralNumber() || !failures.canConvertToInt()
                || failures.intValue() < 0 || failures.intValue() > samples.intValue()) {
            return null;
        }
        Double latencyMillis = null;
        if (samples.intValue() == 0) {
            if (!latency.isMissingNode() && !latency.isNull()) {
                return null;
            }
        } else {
            if (!latency.isNumber() || !Double.isFinite(latency.doubleValue()) || latency.doubleValue() < 0) {
                return null;
            }
            latencyMillis = latency.doubleValue();
        }
        return new WorkerMetrics(sequence, receivedAtNanos, samples.intValue(), failures.intValue(), latencyMillis);
    }

    public long getSequence() {
        return sequence;
    }

    public long getReceivedAtNanos() {
        return receivedAtNanos;
    }

    public int getSampleCount() {
        return sampleCount;
    }

    public int getFailureCount() {
        return failureCount;
    }

    public Double getEwmaLatencyMillis() {
        return ewmaLatencyMillis;
    }
}
