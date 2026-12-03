package dev.asteria.broker.trigger;

import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RetryConfigurationTest {
    @Test
    void rejectsFractionalBudgetInsteadOfCoercingIt() {
        assertThrows(IllegalArgumentException.class,
                () -> Json.read("{\"maxRetry\":1.5}", RetryConfiguration.class));
    }

    @Test
    void fixedRoundTripOmitsExponentialFields() {
        RetryConfiguration retry = new RetryConfiguration(2, 750);
        assertEquals(750L, retry.getRetryIntervalMillis());
        assertFalse(Json.read(Json.write(retry), com.fasterxml.jackson.databind.JsonNode.class).has("baseDelayMillis"));
        RetryConfiguration copy = Json.read(Json.write(retry), RetryConfiguration.class);
        assertEquals(2, copy.getMaxRetry());
        assertEquals(750L, copy.getRetryIntervalMillis());
    }

    @Test
    void acceptsExponentialAndNormalizesBudgetAlias() {
        RetryConfiguration retry = Json.read("""
                {"type":"EXPONENTIAL","maxAttempts":4,"baseDelayMillis":1000,"maxDelayMillis":8000}
                """, RetryConfiguration.class);
        assertEquals(3, retry.getMaxRetry());
        assertEquals(Json.read(Json.write(retry), com.fasterxml.jackson.databind.JsonNode.class), Json.read(Json.write(
                Json.read(Json.write(retry), RetryConfiguration.class)), com.fasterxml.jackson.databind.JsonNode.class));
        assertFalse(Json.read(Json.write(retry), com.fasterxml.jackson.databind.JsonNode.class).has("retryIntervalMillis"));
        assertFalse(Json.read(Json.write(retry), com.fasterxml.jackson.databind.JsonNode.class).has("policy"));
    }
}
