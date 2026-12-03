package dev.asteria.storage.retry;

import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.Random;
import static org.junit.jupiter.api.Assertions.*;

class RetryPolicyTest {
    @Test
    void validatesBudgetAliasesAndStrictNumericFields() {
        assertEquals(2147483648L, policy("{\"maxAttempts\":2147483648}").getMaxAttempts());
        for (String json : new String[]{"{\"maxRetry\":1.2}", "{\"maxAttempts\":0}",
                "{\"maxAttempts\":3,\"maxRetry\":1}", "{\"type\":\"OTHER\"}",
                "{\"baseDelayMillis\":3}", "{\"retryIntervalMillis\":-1}", "{\"maxRetry\":2147483648}",
                "{\"maxAttempts\":2147483649}", "{\"maxRetry\":null}",
                "{\"type\":\"EXPONENTIAL\",\"baseDelayMillis\":3,\"maxDelayMillis\":2}",
                "{\"type\":\"EXPONENTIAL\",\"baseDelayMillis\":1.5,\"maxDelayMillis\":2}",
                "{\"type\":\"EXPONENTIAL\",\"baseDelayMillis\":1,\"maxDelayMillis\":2,\"multiplier\":0.9}",
                "{\"type\":\"EXPONENTIAL\",\"baseDelayMillis\":1,\"maxDelayMillis\":2,\"jitterRatio\":1.1}",
                "{\"type\":\"EXPONENTIAL\",\"baseDelayMillis\":1,\"maxDelayMillis\":2,\"retryIntervalMillis\":0}"}) {
            assertThrows(IllegalArgumentException.class, () -> policy(json), json);
        }
        assertEquals(0, RetryPolicy.fromJson(null).getMaxRetry());
    }

    @Test
    void exponentialDefaultsAndBoundedDeterministicJitter() {
        RetryPolicy policy = exponential(1000, 8000, "");
        assertEquals(.2, policy.getJitterRatio());
        RetryDelayCalculator calculator = new RetryDelayCalculator();
        assertEquals(1000, calculator.delayMillis(policy, 0, .5));
        assertEquals(2000, calculator.delayMillis(policy, 1, .5));
        assertEquals(4000, calculator.delayMillis(policy, 2, .5));
        assertEquals(8000, calculator.delayMillis(policy, 3, .5));
        Random random = new Random(73);
        for (int i = 0; i < 1000; i++) {
            long delay = calculator.delayMillis(policy, 1, random.nextDouble());
            assertTrue(delay >= 1600 && delay < 2400);
        }
        assertEquals(8000, calculator.delayMillis(policy, Integer.MAX_VALUE, .99));
    }

    @Test
    void jitterEndpointsAndSeededSequencesAreBoundedAndRepeatable() {
        RetryPolicy policy = exponential(1000, 8000, "");
        RetryDelayCalculator calculator = new RetryDelayCalculator();
        assertEquals(800, calculator.delayMillis(policy, 0, 0));
        assertEquals(1199, calculator.delayMillis(policy, 0, Math.nextDown(1.0)));
        assertEquals(6400, calculator.delayMillis(policy, 3, 0));
        assertEquals(8000, calculator.delayMillis(policy, 3, Math.nextDown(1.0)));
        RetryPolicy fullJitter = exponential(1000, 8000, ",\"jitterRatio\":1");
        assertEquals(0, calculator.delayMillis(fullJitter, 0, 0));
        assertEquals(1999, calculator.delayMillis(fullJitter, 0, Math.nextDown(1.0)));
        Random first = new Random(8102);
        Random second = new Random(8102);
        for (int index = 0; index < 100; index++) {
            assertEquals(calculator.delayMillis(policy, index, first.nextDouble()),
                    calculator.delayMillis(policy, index, second.nextDouble()));
        }
        for (double invalid : new double[]{-0.1, 1, Double.NaN, Double.POSITIVE_INFINITY}) {
            assertThrows(IllegalArgumentException.class, () -> calculator.delayMillis(policy, 0, invalid));
        }
    }

    @Test
    void extremeValuesRemainExactAndSaturate() {
        RetryDelayCalculator calculator = new RetryDelayCalculator();
        assertEquals(Long.MAX_VALUE - 1, calculator.delayMillis(
                exponential(Long.MAX_VALUE - 1, Long.MAX_VALUE, ",\"jitterRatio\":0"), 0, .5));
        assertEquals(Long.MAX_VALUE, calculator.delayMillis(
                exponential(1, Long.MAX_VALUE, ",\"jitterRatio\":0"), Integer.MAX_VALUE, .5));
        assertEquals(0, calculator.delayMillis(exponential(0, 10, ""), Integer.MAX_VALUE, .5));
        assertEquals(7, calculator.delayMillis(exponential(7, 100, ",\"multiplier\":1,\"jitterRatio\":0"), Integer.MAX_VALUE, .5));
        assertEquals(17, calculator.delayMillis(RetryPolicy.fixed(1, 17), 3, Double.NaN));
        assertEquals(Instant.ofEpochMilli(Long.MAX_VALUE), RetryDelayCalculator.nextRetryAt(
                Instant.ofEpochMilli(Long.MAX_VALUE - 1), 2));
        assertEquals(Instant.ofEpochMilli(15), RetryDelayCalculator.nextRetryAt(Instant.ofEpochMilli(10), 5));
    }

    private RetryPolicy exponential(long base, long cap, String extra) {
        return policy("{\"type\":\"EXPONENTIAL\",\"baseDelayMillis\":" + base
                + ",\"maxDelayMillis\":" + cap + extra + "}");
    }

    private RetryPolicy policy(String json) {
        return RetryPolicy.fromJson(Json.read(json, com.fasterxml.jackson.databind.JsonNode.class));
    }
}
