package dev.asteria.broker.worker.selection;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** A worker tag condition used while selecting eligible workers. */
public final class TagFilter {
    public static final String EXISTS = "exists";
    public static final String NOT_EXISTS = "not_exists";
    public static final String EQUALS = "equals";
    public static final String NOT_EQUALS = "not_equals";
    public static final String REGEX = "regex";

    private final String tagName;
    private final String condition;
    private final String tagValue;

    /** Creates a tag filter; validation is deferred so incomplete drafts can be saved. */
    @JsonCreator
    public TagFilter(@JsonProperty("tagName") String tagName,
                     @JsonProperty("condition") String condition,
                     @JsonProperty("tagValue") String tagValue) {
        this.tagName = tagName;
        this.condition = condition;
        this.tagValue = tagValue;
    }

    /** Checks the tag name, condition, required value, and regular expression syntax. */
    public void validate() {
        validateFields(true);
    }

    private void validateFields(boolean validatePattern) {
        if (tagName == null || tagName.isBlank()) {
            throw new IllegalArgumentException("Tag name must not be blank");
        }
        if (!EXISTS.equals(condition) && !NOT_EXISTS.equals(condition)
                && !EQUALS.equals(condition) && !NOT_EQUALS.equals(condition)
                && !REGEX.equals(condition)) {
            throw new IllegalArgumentException("Unknown tag condition: " + condition);
        }
        if (EXISTS.equals(condition) || NOT_EXISTS.equals(condition)) {
            return;
        }
        if (tagValue == null) {
            throw new IllegalArgumentException(condition + " requires a tag value");
        }
        if (validatePattern && REGEX.equals(condition)) {
            try {
                Pattern.compile(tagValue);
            } catch (PatternSyntaxException exception) {
                throw new IllegalArgumentException("Invalid tag regular expression", exception);
            }
        }
    }

    /** Compiles the filter into a predicate, compiling regex only once for that selection. */
    public Predicate<Map<String, Set<String>>> prepare() {
        validateFields(false);
        Pattern pattern = REGEX.equals(condition) ? Pattern.compile(tagValue) : null;
        return workerTags -> {
            Set<String> values = workerTags == null ? null : workerTags.get(tagName);
            boolean present = values != null && !values.isEmpty();
            if (EXISTS.equals(condition)) {
                return present;
            }
            if (NOT_EXISTS.equals(condition)) {
                return !present;
            }
            if (!present) {
                return false;
            }
            if (EQUALS.equals(condition)) {
                return values.stream().anyMatch(tagValue::equals);
            }
            if (NOT_EQUALS.equals(condition)) {
                return values.stream().noneMatch(tagValue::equals);
            }
            return values.stream().anyMatch(value -> pattern.matcher(value).find());
        };
    }

    public String getTagName() {
        return tagName;
    }

    public String getCondition() {
        return condition;
    }

    public String getTagValue() {
        return tagValue;
    }
}
