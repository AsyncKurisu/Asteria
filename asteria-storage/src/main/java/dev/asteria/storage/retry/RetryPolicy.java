package dev.asteria.storage.retry;

import com.fasterxml.jackson.databind.JsonNode;

/** Immutable, validated retry budget and delay policy. */
public final class RetryPolicy {
    private final int maxRetry;
    private final String type;
    private final long baseDelayMillis;
    private final long maxDelayMillis;
    private final double multiplier;
    private final double jitterRatio;

    private RetryPolicy(int maxRetry, String type, long base, long cap, double multiplier, double jitter) {
        this.maxRetry = maxRetry;
        this.type = type;
        this.baseDelayMillis = base;
        this.maxDelayMillis = cap;
        this.multiplier = multiplier;
        this.jitterRatio = jitter;
    }

    public static RetryPolicy fixed(int maxRetry, long intervalMillis) {
        if (maxRetry < 0 || intervalMillis < 0) {
            throw new IllegalArgumentException("Retry budget and delay must be nonnegative");
        }
        return new RetryPolicy(maxRetry, "FIXED", intervalMillis, intervalMillis, 1, 0);
    }

    /** Reads both legacy maxRetry and total maxAttempts budgets without numeric coercion. */
    public static RetryPolicy fromJson(JsonNode node) {
        if (node == null || node.isNull()) {
            return fixed(0, 0);
        }
        if (!node.isObject()) {
            throw new IllegalArgumentException("Retry policy must be an object");
        }
        long retries = integer(node, "maxRetry", 0);
        if (retries < 0 || retries > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("maxRetry is outside the supported range");
        }
        if (node.has("maxAttempts")) {
            long attempts = integer(node, "maxAttempts", 1);
            if (attempts < 1 || attempts > 2147483648L
                    || (node.has("maxRetry") && attempts != retries + 1)) {
                throw new IllegalArgumentException("Invalid or conflicting attempt budget");
            }
            retries = attempts - 1;
        }
        JsonNode typeNode = node.get("type");
        if (typeNode != null && !typeNode.isTextual()) {
            throw new IllegalArgumentException("Retry type must be a string");
        }
        String type = typeNode == null ? "FIXED" : typeNode.textValue();
        if ("FIXED".equals(type)) {
            for (String field : new String[]{"baseDelayMillis", "maxDelayMillis", "multiplier", "jitterRatio"}) {
                if (node.has(field)) {
                    throw new IllegalArgumentException(field + " is only valid for EXPONENTIAL");
                }
            }
            return fixed((int) retries, integer(node, "retryIntervalMillis", 0));
        }
        if (!"EXPONENTIAL".equals(type) || node.has("retryIntervalMillis")
                || !node.has("baseDelayMillis") || !node.has("maxDelayMillis")) {
            throw new IllegalArgumentException("Invalid retry type or delay fields");
        }
        long base = integer(node, "baseDelayMillis", 0);
        long cap = integer(node, "maxDelayMillis", 0);
        double multiplier = decimal(node, "multiplier", 2);
        double jitter = decimal(node, "jitterRatio", .2);
        if (base < 0 || cap < base || multiplier < 1 || jitter < 0 || jitter > 1) {
            throw new IllegalArgumentException("Invalid exponential retry parameters");
        }
        return new RetryPolicy((int) retries, type, base, cap, multiplier, jitter);
    }

    private static long integer(JsonNode node, String name, long fallback) {
        JsonNode value = node.get(name);
        if (value == null) {
            return fallback;
        }
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException(name + " must be an integer in the long range");
        }
        return value.longValue();
    }

    private static double decimal(JsonNode node, String name, double fallback) {
        JsonNode value = node.get(name);
        if (value == null) {
            return fallback;
        }
        if (!value.isNumber() || !Double.isFinite(value.doubleValue())) {
            throw new IllegalArgumentException(name + " must be finite numeric value");
        }
        return value.doubleValue();
    }

    public int getMaxRetry() {
        return maxRetry;
    }

    public long getMaxAttempts() {
        return (long) maxRetry + 1;
    }

    public String getType() {
        return type;
    }

    public long getBaseDelayMillis() {
        return baseDelayMillis;
    }

    public long getMaxDelayMillis() {
        return maxDelayMillis;
    }

    public double getMultiplier() {
        return multiplier;
    }

    public double getJitterRatio() {
        return jitterRatio;
    }

    public Long getRetryIntervalMillis() {
        return "FIXED".equals(type) ? baseDelayMillis : null;
    }

}
