package dev.asteria.common.json;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.io.IOException;
import java.lang.reflect.Type;
import java.util.Objects;

/**
 * Shared JSON contract: ISO-8601 time, JDK8 values and tolerant unknown fields.
 * The configured mapper is private and never mutated after initialization.
 */
public final class Json {
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .addModule(new Jdk8Module())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS)
            .disable(DeserializationFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .serializationInclusion(JsonInclude.Include.NON_NULL)
            .build();

    private Json() {
    }

    /** Serializes a value; a null root becomes the JSON literal null. */
    public static String write(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Cannot serialize JSON", exception);
        }
    }

    /** Serializes directly to UTF-8 bytes, including JSON quoting and escaping. */
    public static byte[] writeBytes(Object value) {
        try {
            return MAPPER.writeValueAsBytes(value);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Cannot serialize JSON", exception);
        }
    }

    public static <T> T read(String json, Class<T> target) {
        return read(json, type(target));
    }

    public static <T> T read(String json, TypeReference<T> target) {
        return read(json, type(Objects.requireNonNull(target).getType()));
    }

    /** Reads a fully resolved type without losing nested generic parameters. */
    public static <T> T read(String json, JavaType target) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(target, "target");
        try {
            return MAPPER.readValue(json, target);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Cannot deserialize JSON", exception);
        }
    }

    public static <T> T read(byte[] json, Class<T> target) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(target, "target");
        try {
            return MAPPER.readValue(json, target);
        } catch (IOException exception) {
            throw new IllegalArgumentException("Cannot deserialize JSON bytes", exception);
        }
    }

    public static JavaType type(Type target) {
        return MAPPER.getTypeFactory().constructType(Objects.requireNonNull(target, "target"));
    }

    public static JsonNode tree(Object value) {
        return MAPPER.valueToTree(value);
    }

    public static <T> T convert(JsonNode value, Class<T> target) {
        return MAPPER.convertValue(value, Objects.requireNonNull(target, "target"));
    }
}
