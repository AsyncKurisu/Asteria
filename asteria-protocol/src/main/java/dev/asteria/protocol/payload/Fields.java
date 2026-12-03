package dev.asteria.protocol.payload;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;

import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Package-local validation shared by concrete wire contracts. */
final class Fields {
    private Fields() {
    }

    static void text(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    static void nonnegative(int value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
    }

    static void attempt(String taskId, String executionId, int attemptNo) {
        text(taskId, "taskId");
        text(executionId, "executionId");
        if (!UUID.fromString(executionId).toString().equals(executionId)) {
            throw new IllegalArgumentException("executionId must be a canonical UUID");
        }
        if (attemptNo <= 0) {
            throw new IllegalArgumentException("attemptNo must be positive");
        }
    }

    /** Rejects JSON coercion so a fractional or textual identity never selects another attempt. */
    static final class AttemptNoDeserializer extends JsonDeserializer<Integer> {
        @Override
        public Integer deserialize(JsonParser parser, DeserializationContext context) throws IOException {
            if (parser.currentToken() != JsonToken.VALUE_NUMBER_INT) {
                throw new IllegalArgumentException("attemptNo must be an integer JSON number");
            }
            return parser.getIntValue();
        }
    }

    static void fencingToken(String token) {
        if (!token.matches("[1-9][0-9]*")) {
            throw new IllegalArgumentException("fencingToken must be a canonical positive decimal long");
        }
        Long.parseLong(token);
    }

    static void renewal(String fencingToken, long renewSeq) {
        text(fencingToken, "fencingToken");
        fencingToken(fencingToken);
        if (renewSeq <= 0) {
            throw new IllegalArgumentException("renewSeq must be positive");
        }
    }

    /** Accepts a renewal sequence without fractional, textual, or overflow coercion. */
    static final class RenewSeqDeserializer extends JsonDeserializer<Long> {
        @Override
        public Long deserialize(JsonParser parser, DeserializationContext context) throws IOException {
            if (parser.currentToken() != JsonToken.VALUE_NUMBER_INT) {
                throw new IllegalArgumentException("renewSeq must be an integer JSON number");
            }
            return parser.getLongValue();
        }
    }

    /** Preserves tokens as strings and rejects Jackson scalar coercion. */
    static final class FencingTokenDeserializer extends JsonDeserializer<String> {
        @Override
        public String deserialize(JsonParser parser, DeserializationContext context) throws IOException {
            if (parser.currentToken() != JsonToken.VALUE_STRING) {
                throw new IllegalArgumentException("fencingToken must be a JSON string");
            }
            return parser.getText();
        }
    }

    /** Accepts only integral JSON numbers that fit in a long. */
    static final class LeaseDurationDeserializer extends JsonDeserializer<Long> {
        @Override
        public Long deserialize(JsonParser parser, DeserializationContext context) throws IOException {
            if (parser.currentToken() != JsonToken.VALUE_NUMBER_INT) {
                throw new IllegalArgumentException("leaseDurationMillis must be an integer JSON number");
            }
            return parser.getLongValue();
        }
    }

    static void report(String jobId, String taskId, String workerId, Instant reportedAt) {
        text(jobId, "jobId");
        text(taskId, "taskId");
        text(workerId, "workerId");
        Objects.requireNonNull(reportedAt, "reportedAt");
    }
}
