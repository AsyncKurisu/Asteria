package dev.asteria.common.json;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.jupiter.api.Test;

import java.time.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class JsonTest {
    static final class Sample {

        private final Instant instant;

        private final LocalDateTime local;

        private final OffsetDateTime offset;

        private final LocalDate date;

        private final Duration duration;

        private final Optional<String> note;

        private final OptionalInt count;

        @JsonCreator
        public Sample(
                @JsonProperty(value = "instant") Instant instant,
                @JsonProperty(value = "local") LocalDateTime local,
                @JsonProperty(value = "offset") OffsetDateTime offset,
                @JsonProperty(value = "date") LocalDate date,
                @JsonProperty(value = "duration") Duration duration,
                @JsonProperty(value = "note") Optional<String> note,
                @JsonProperty(value = "count") OptionalInt count) {
            this.instant = instant;
            this.local = local;
            this.offset = offset;
            this.date = date;
            this.duration = duration;
            this.note = note;
            this.count = count;
        }

        public Instant getInstant() {
            return instant;
        }

        public LocalDateTime getLocal() {
            return local;
        }

        public OffsetDateTime getOffset() {
            return offset;
        }

        public LocalDate getDate() {
            return date;
        }

        public Duration getDuration() {
            return duration;
        }

        public Optional<String> getNote() {
            return note;
        }

        public OptionalInt getCount() {
            return count;
        }
    }
    static final class Box<T> {

        private final T value;

        @JsonCreator
        public Box(
                @JsonProperty(value = "value") T value) {
            this.value = value;
        }

        public T getValue() {
            return value;
        }
    }
    enum Choice { YES, NO }

    @Test
    void preservesJavaTimeAndJdk8Values() {
        Sample sample = new Sample(Instant.parse("2026-10-08T12:00:00.123456789Z"),
                LocalDateTime.parse("2026-10-08T20:00:00.123456789"),
                OffsetDateTime.parse("2026-10-08T20:00:00+08:00"),
                LocalDate.of(2026, 10, 8), Duration.ofMillis(1234),
                Optional.of("中文"), OptionalInt.of(3));
        String encoded = Json.write(sample);
        assertTrue(encoded.contains("2026-10-08T12:00:00.123456789Z"));
        assertTrue(encoded.contains("2026-10-08T20:00:00.123456789"));
        Sample decoded = Json.read(encoded, Sample.class);
        assertEquals(sample.getInstant(), decoded.getInstant());
        assertEquals(sample.getLocal(), decoded.getLocal());
        assertEquals(sample.getOffset(), decoded.getOffset());
        assertEquals(sample.getDate(), decoded.getDate());
        assertEquals(sample.getDuration(), decoded.getDuration());
        assertEquals(sample.getNote(), decoded.getNote());
        assertEquals(sample.getCount(), decoded.getCount());
    }

    @Test
    void preservesNestedGenericTypes() {
        var type = new TypeReference<Box<List<Instant>>>() {};
        var value = new Box<>(List.of(Instant.EPOCH));
        assertEquals(value.getValue(), Json.read(Json.write(value), type).getValue());
        Box<List<Instant>> decoded = Json.read(Json.write(value), Json.type(type.getType()));
        assertEquals(value.getValue(), decoded.getValue());
    }

    @Test
    void handlesNullAndAbsentOptionalWithoutTreatingBlankAsNull() {
        assertEquals("null", Json.write(null));
        assertNull(Json.read("null", Sample.class));
        assertEquals("{}", Json.write(new Box<>(null)));
        Box<Optional<String>> empty = Json.read("{}", new TypeReference<Box<Optional<String>>>() {});
        assertEquals(Optional.empty(), empty.getValue());
        assertEquals(Optional.empty(), Json.read("{\"value\":null}",
                new TypeReference<Box<Optional<String>>>() {}).getValue());
        assertThrows(IllegalArgumentException.class, () -> Json.read(" ", Sample.class));
        assertThrows(NullPointerException.class, () -> Json.read((String) null, Sample.class));
    }

    @Test
    void toleratesUnknownFieldsButRejectsInvalidEnumsAndTrailingContent() {
        assertEquals("ok", Json.read("{\"value\":\"ok\",\"future\":1}",
                new TypeReference<Box<String>>() {}).getValue());
        assertThrows(IllegalArgumentException.class, () -> Json.read("\"MAYBE\"", Choice.class));
        assertThrows(IllegalArgumentException.class, () -> Json.read("0", Choice.class));
        assertThrows(IllegalArgumentException.class, () -> Json.read("{} {}", Sample.class));
        assertThrows(IllegalArgumentException.class, () -> Json.read("{broken", Sample.class));
    }

    @Test
    void supportsUtf8BytesAndJsonTrees() {
        String text = "订单✓";
        assertEquals(text, Json.read(Json.writeBytes(text), String.class));
        assertEquals(text, Json.tree(text).textValue());
        assertEquals(text, Json.convert(Json.tree(text), String.class));
    }
}
