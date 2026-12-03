package dev.asteria.storage;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RebalancePlannerTest {
    @Test
    void expandsTwoToThreeToFourWithMinimalMovementAndStableRemainder() {
        Map<Integer, String> original = ownership(64, "a", "b");
        Map<Integer, String> three = plan(original, List.of("c", "b", "a"), Map.of(), Set.of());
        assertEquals(Map.of("a", 22L, "b", 21L, "c", 21L), counts(three));
        assertEquals(21, movements(original, three));
        Map<Integer, String> four = plan(three, List.of("d", "c", "b", "a"), Map.of(), Set.of());
        assertEquals(Map.of("a", 16L, "b", 16L, "c", 16L, "d", 16L), counts(four));
        assertEquals(16, movements(three, four));
        assertEquals(four, plan(four, List.of("a", "b", "c", "d"), Map.of(), Set.of()));
        assertEquals(Map.of("a", 32L, "b", 32L), counts(original));
    }

    @Test
    void remainderPrefersAlreadyRetainedOwnershipBeforeBrokerId() {
        Map<Integer, String> original = new TreeMap<>(Map.of(0, "b", 1, "b", 2, "b", 3, "a", 4, "c"));
        Map<Integer, String> layout = plan(original, List.of("a", "b", "c"), Map.of(), Set.of());
        assertEquals(2L, counts(layout).get("b"));
        assertEquals(1, movements(original, layout));
    }

    @Test
    void pendingMovesCountAtTargetAndBlockedBucketsStayWhileAlternativesMove() {
        Map<Integer, String> original = ownership(8, "a", "b");
        Map<Integer, String> layout = plan(original, List.of("a", "b", "c"), Map.of(6, "c"), Set.of(0));
        assertEquals("a", layout.get(0));
        assertEquals("c", layout.get(6));
        assertEquals(Map.of("a", 3L, "b", 3L, "c", 2L), counts(layout));
        assertEquals(2, movements(original, layout));
    }

    @Test
    void retirementMovesOnlyRetiringOwnerAndNoTargetPreservesLayout() {
        Map<Integer, String> original = ownership(8, "a", "b");
        assertEquals(Map.of("b", 8L), counts(plan(original, List.of("b"), Map.of(), Set.of())));
        assertEquals(original, plan(original, List.of(), Map.of(), Set.of()));
    }

    private Map<Integer, String> plan(Map<Integer, String> owners, List<String> members,
                                      Map<Integer, String> pending, Set<Integer> blocked) {
        return RebalancePlanner.plan(owners, members, pending, blocked);
    }

    private Map<Integer, String> ownership(int count, String first, String second) {
        Map<Integer, String> result = new LinkedHashMap<>();
        for (int bucket = 0; bucket < count; bucket++) {
            result.put(bucket, bucket < count / 2 ? first : second);
        }
        return result;
    }

    private Map<String, Long> counts(Map<Integer, String> layout) {
        return layout.values().stream().collect(java.util.stream.Collectors.groupingBy(value -> value,
                TreeMap::new, java.util.stream.Collectors.counting()));
    }

    private long movements(Map<Integer, String> original, Map<Integer, String> target) {
        return original.entrySet().stream().filter(entry -> !entry.getValue().equals(target.get(entry.getKey()))).count();
    }
}
