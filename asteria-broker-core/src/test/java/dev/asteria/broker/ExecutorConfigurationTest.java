package dev.asteria.broker;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.worker.selection.DispatchOptions;
import dev.asteria.broker.worker.selection.TagFilter;
import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ExecutorConfigurationTest {
    @Test
    void incompleteDraftIsAllowedButCannotPublish() {
        ExecutorConfiguration draft = Json.read("{\"applicationName\":\"orders\"}", ExecutorConfiguration.class);
        assertThrows(IllegalArgumentException.class, draft::validate);
        ExecutorConfiguration valid = Json.read("{\"applicationName\":\"orders\",\"executorName\":\"charge\",\"parameters\":{\"amount\":3}}",
                ExecutorConfiguration.class);
        valid.validate();
        ((com.fasterxml.jackson.databind.node.ObjectNode) valid.getParameters()).removeAll();
        assertEquals(3, valid.getParameters().get("amount").asInt());
        assertEquals(Json.tree(Json.write(valid)), Json.tree(Json.write(Json.read(Json.write(valid), ExecutorConfiguration.class))));
    }

    @Test
    void legacyConstructorAndMissingDispatchUseRandomDefaults() {
        ExecutorConfiguration legacy = new ExecutorConfiguration("orders", "charge", null);
        ExecutorConfiguration fromJson = Json.read("{\"applicationName\":\"orders\",\"executorName\":\"charge\"}",
                ExecutorConfiguration.class);

        assertEquals("RANDOM", legacy.getDispatch().getLoadBalanceType());
        assertEquals("RANDOM", fromJson.getDispatch().getLoadBalanceType());
        assertEquals("RANDOM", new ExecutorConfiguration("orders", "charge", null, null)
                .getDispatch().getLoadBalanceType());
    }

    @Test
    void retryAndTimeoutDefaultsPreserveLegacyConfiguration() {
        ExecutorConfiguration configuration = Json.read(
                "{\"applicationName\":\"orders\",\"executorName\":\"charge\"}",
                ExecutorConfiguration.class);

        assertEquals(0, configuration.getRetry().getMaxRetry());
        assertEquals(0, configuration.getRetry().getRetryIntervalMillis());
        assertEquals(0, configuration.getTimeoutMillis());
        configuration.validate();
    }

    @Test
    void executionModeDefaultsToSingleAndAcceptsBroadcast() {
        ExecutorConfiguration legacy = new ExecutorConfiguration("orders", "charge", null);
        ExecutorConfiguration broadcast = Json.read("""
                {"applicationName":"orders","executorName":"charge","executionMode":"BROADCAST"}
                """, ExecutorConfiguration.class);

        assertEquals("SINGLE", legacy.getExecutionMode());
        assertEquals("BROADCAST", broadcast.getExecutionMode());
        assertThrows(IllegalArgumentException.class, () -> new ExecutorConfiguration(
                "orders", "charge", null, null, null, null, null, "UNKNOWN").validate());
    }

    @Test
    void retryAndTimeoutConfigurationRoundTripAndRejectNegativeValues() {
        ExecutorConfiguration configuration = Json.read("""
                {"applicationName":"orders","executorName":"charge","timeoutMillis":5000,
                 "retry":{"maxRetry":2,"retryIntervalMillis":750}}
                """, ExecutorConfiguration.class);

        ExecutorConfiguration copy = Json.read(Json.write(configuration), ExecutorConfiguration.class);
        assertEquals(5000, copy.getTimeoutMillis());
        assertEquals(2, copy.getRetry().getMaxRetry());
        assertEquals(750, copy.getRetry().getRetryIntervalMillis());
        copy.validate();

        assertThrows(IllegalArgumentException.class, () -> Json.read("""
                {"applicationName":"orders","executorName":"charge",
                 "retry":{"maxRetry":-1,"retryIntervalMillis":0}}
                """, ExecutorConfiguration.class));
        ExecutorConfiguration invalidTimeout = Json.read("""
                {"applicationName":"orders","executorName":"charge","timeoutMillis":-1}
                """, ExecutorConfiguration.class);
        assertThrows(IllegalArgumentException.class, invalidTimeout::validate);
    }

    @Test
    void dispatchOptionsSurviveJsonRoundTripForEachStrategy() {
        List<String> strategies = List.of("RANDOM", "ROUND_ROBIN", "CONSISTENT_HASH", "APPOINT");
        for (String strategy : strategies) {
            DispatchOptions options = new DispatchOptions(strategy,
                    "CONSISTENT_HASH".equals(strategy) ? "accountId" : null,
                    "APPOINT".equals(strategy) ? "worker-7" : null,
                    List.of(new TagFilter("region", "equals", "west")));
            ExecutorConfiguration original = new ExecutorConfiguration("orders", "charge", null, options);

            ExecutorConfiguration copy = Json.read(Json.write(original), ExecutorConfiguration.class);
            assertEquals(Json.tree(Json.write(original)), Json.tree(Json.write(copy)));
            copy.getDispatch().validate();
        }
    }

    @Test
    void draftCanRetainUnknownAndIncompleteDispatchUntilPublication() {
        ExecutorConfiguration unknown = Json.read("{\"dispatch\":{\"loadBalanceType\":\"FUTURE\"}}",
                ExecutorConfiguration.class);
        ExecutorConfiguration incompleteHash = Json.read("{\"dispatch\":{\"loadBalanceType\":\"CONSISTENT_HASH\"}}",
                ExecutorConfiguration.class);
        ExecutorConfiguration incompleteAppoint = Json.read("{\"dispatch\":{\"loadBalanceType\":\"APPOINT\"}}",
                ExecutorConfiguration.class);

        assertEquals("FUTURE", unknown.getDispatch().getLoadBalanceType());
        assertThrows(IllegalArgumentException.class, unknown.getDispatch()::validate);
        assertThrows(IllegalArgumentException.class, incompleteHash.getDispatch()::validate);
        assertThrows(IllegalArgumentException.class, incompleteAppoint.getDispatch()::validate);
    }

    @Test
    void tagFiltersUseAnyValueAndAndAcrossFilters() {
        Map<String, Set<String>> tags = new HashMap<>();
        tags.put("region", Set.of("east", "west"));
        tags.put("tier", Set.of("gold"));

        DispatchOptions options = new DispatchOptions("RANDOM", null, null, List.of(
                new TagFilter("region", "equals", "west"),
                new TagFilter("tier", "not_equals", "silver")));
        options.validate();
        assertTrue(options.prepareTagPredicates().test(tags));
        assertFalse(new TagFilter("region", "equals", "north").prepare().test(tags));
        assertFalse(new TagFilter("absent", "not_equals", "x").prepare().test(tags));
    }

    @Test
    void tagPresenceAndMissingOrEmptyValuesHaveDefinedSemantics() {
        Map<String, Set<String>> tags = new HashMap<>();
        tags.put("empty", Set.of());
        tags.put("present", Set.of("value"));

        assertTrue(new TagFilter("present", "exists", null).prepare().test(tags));
        assertTrue(new TagFilter("present", "exists", "ignored").prepare().test(tags));
        assertTrue(new TagFilter("empty", "not_exists", null).prepare().test(tags));
        assertTrue(new TagFilter("empty", "not_exists", "ignored").prepare().test(tags));
        assertTrue(new TagFilter("missing", "not_exists", null).prepare().test(tags));
        assertFalse(new TagFilter("empty", "exists", null).prepare().test(tags));
    }

    @Test
    void regexUsesFindAndInvalidPatternIsDeferredToValidation() {
        Map<String, Set<String>> tags = Map.of("region", Set.of("north-west", "south"));
        TagFilter regex = new TagFilter("region", "regex", "west");
        assertTrue(regex.prepare().test(tags));

        TagFilter invalid = new TagFilter("region", "regex", "[");
        assertThrows(IllegalArgumentException.class, invalid::validate);
        assertThrows(IllegalArgumentException.class, invalid::prepare);
        assertThrows(IllegalArgumentException.class,
                () -> new DispatchOptions("RANDOM", null, null, List.of(invalid)).validate());
    }

    @Test
    void dispatchOptionsCopyTagFilterListOnInputAndOutput() {
        List<TagFilter> filters = new ArrayList<>();
        filters.add(new TagFilter("region", "exists", null));
        DispatchOptions options = new DispatchOptions("RANDOM", null, null, filters);

        filters.clear();
        assertEquals(1, options.getTagFilters().size());
        assertThrows(UnsupportedOperationException.class,
                () -> options.getTagFilters().add(new TagFilter("tier", "exists", null)));
    }
}

