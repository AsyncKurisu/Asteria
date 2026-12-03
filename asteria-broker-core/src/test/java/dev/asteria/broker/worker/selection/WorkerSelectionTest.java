package dev.asteria.broker.worker.selection;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;
import dev.asteria.common.json.Json;
import dev.asteria.storage.WorkerRegistration;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntUnaryOperator;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class WorkerSelectionTest {
    @Test
    void filterAppliesApplicationExecutorOnlineEnabledAndCapacityAndSortsIds() {
        List<RegisteredWorker> workers = List.of(
                worker("w-z", "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, true),
                worker("w-a", "orders", Set.of("charge"), Map.of(), 1, 1, 1, 1, true),
                worker("w-b", "orders", Set.of("charge"), Map.of(), 1, 1, 1, 1, true),
                worker("w-c", "billing", Set.of("charge"), Map.of(), 0, 0, 1, 1, true),
                worker("w-d", "orders", Set.of("other"), Map.of(), 0, 0, 1, 1, true),
                worker("w-e", "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, false),
                worker("w-f", "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, true));
        ExecutorConfiguration config = configuration("orders", "charge");
        Map<String, Boolean> enabled = Map.of("w-z", true, "w-a", true, "w-b", false,
                "w-c", true, "w-d", true, "w-e", true);

        List<RegisteredWorker> selected = WorkerFilter.filter(workers, config, enabled);

        assertEquals(List.of("w-z"), ids(selected));
    }

    @Test
    void filterTreatsEitherFreeExecutionOrFreeQueueSlotAsCapacity() {
        List<RegisteredWorker> workers = List.of(
                worker("active-free", "orders", Set.of("charge"), Map.of(), 0, 1, 1, 1, true),
                worker("queue-free", "orders", Set.of("charge"), Map.of(), 1, 0, 1, 1, true),
                worker("full", "orders", Set.of("charge"), Map.of(), 1, 1, 1, 1, true),
                worker("zero-queue", "orders", Set.of("charge"), Map.of(), 1, 0, 1, 0, true));

        List<RegisteredWorker> selected = WorkerFilter.filter(workers, configuration("orders", "charge"),
                Map.of("active-free", true, "queue-free", true, "full", true, "zero-queue", true));

        assertEquals(List.of("active-free", "queue-free"), ids(selected));
    }

    @Test
    void broadcastCandidatesIgnoreCapacityButKeepAvailabilityAndTagFilters() {
        List<RegisteredWorker> workers = List.of(
                worker("full-match", "orders", Set.of("charge"), Map.of("region", Set.of("east")),
                        1, 1, 1, 1, true),
                worker("disabled", "orders", Set.of("charge"), Map.of("region", Set.of("east")),
                        1, 1, 1, 1, true),
                worker("wrong-tag", "orders", Set.of("charge"), Map.of("region", Set.of("west")),
                        0, 0, 1, 1, true));
        ExecutorConfiguration config = Json.read("""
                {"applicationName":"orders","executorName":"charge","executionMode":"BROADCAST",
                 "dispatch":{"tagFilters":[{"tagName":"region","condition":"equals","tagValue":"east"}]}}
                """, ExecutorConfiguration.class);

        List<RegisteredWorker> candidates = WorkerFilter.broadcastCandidates(workers, config,
                Map.of("full-match", true, "disabled", false, "wrong-tag", true));

        assertEquals(List.of("full-match"), ids(candidates));
    }

    @Test
    void filterCombinesEveryTagFilterWithAndSemantics() {
        List<RegisteredWorker> workers = List.of(
                worker("both", "orders", Set.of("charge"), Map.of("region", Set.of("west", "east"),
                        "tier", Set.of("gold")), 0, 0, 1, 1, true),
                worker("one", "orders", Set.of("charge"), Map.of("region", Set.of("west"),
                        "tier", Set.of("silver")), 0, 0, 1, 1, true));
        DispatchOptions dispatch = new DispatchOptions("RANDOM", null, null, List.of(
                new TagFilter("region", "equals", "east"),
                new TagFilter("tier", "equals", "gold")));
        ExecutorConfiguration config = new ExecutorConfiguration("orders", "charge", null, dispatch);

        List<RegisteredWorker> selected = WorkerFilter.filter(workers, config, Map.of("both", true, "one", true));

        assertEquals(List.of("both"), ids(selected));
    }

    @Test
    void randomSelectionUsesInjectedIndexOverSortedCandidates() {
        WorkerSelectors selectors = selectors(bound -> bound - 1);
        List<RegisteredWorker> candidates = List.of(
                worker("w-c", "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, true),
                worker("w-a", "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, true),
                worker("w-b", "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, true));

        assertEquals("w-c", selectors.select("orders", "charge", options("RANDOM"), candidates)
                .orElseThrow().getRegistration().getWorkerId());
    }

    @Test
    void randomSelectionPassesCandidateCountAndHandlesEmptyList() {
        List<Integer> bounds = new ArrayList<>();
        WorkerSelectors selectors = selectors(bound -> {
            bounds.add(bound);
            return 0;
        });
        List<RegisteredWorker> candidates = workers("w-a", "w-b", "w-c");

        assertTrue(selectors.select("orders", "charge", options("RANDOM"), List.of()).isEmpty());
        assertEquals("w-a", selectors.select("orders", "charge", options("RANDOM"), candidates)
                .orElseThrow().getRegistration().getWorkerId());
        assertEquals(List.of(3), bounds);
    }

    @Test
    void randomSelectionHonorsEachInjectedIndexAndSingleCandidate() {
        List<RegisteredWorker> candidates = workers("w-a", "w-b", "w-c");
        for (int index = 0; index < candidates.size(); index++) {
            int selectedIndex = index;
            WorkerSelectors selectors = selectors(bound -> selectedIndex);
            assertEquals("w-" + (char) ('a' + index), selectors.select("orders", "charge",
                    options("RANDOM"), candidates).orElseThrow().getRegistration().getWorkerId());
        }

        WorkerSelectors single = selectors(bound -> {
            assertEquals(1, bound);
            return 0;
        });
        assertEquals("only", single.select("orders", "charge", options("RANDOM"), workers("only"))
                .orElseThrow().getRegistration().getWorkerId());
    }

    @Test
    void appointIsStrictAndNeverFallsBackToAnotherCandidate() {
        WorkerSelectors selectors = selectors(bound -> 0);
        DispatchOptions appoint = new DispatchOptions("APPOINT", null, "missing-worker", List.of());

        assertTrue(selectors.select("orders", "charge", appoint, workers("w-a", "w-b")).isEmpty());
        assertEquals("w-b", selectors.select("orders", "charge",
                new DispatchOptions("APPOINT", null, "w-b", List.of()), workers("w-a", "w-b"))
                .orElseThrow().getRegistration().getWorkerId());
        assertTrue(selectors.select("orders", "charge", appoint, List.of()).isEmpty());
    }

    @Test
    void roundRobinUsesEqualSmoothWeightsAndIndependentApplicationExecutorScopes() {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> candidates = workers("w-a", "w-b", "w-c");

        assertEquals(List.of("w-a", "w-b", "w-c", "w-a", "w-b", "w-c"),
                selectMany(selectors, "orders", "charge", candidates, 6));
        assertEquals("w-a", selectors.select("orders", "charge", options("ROUND_ROBIN"),
                List.of(candidates.get(2), candidates.get(1), candidates.get(0)))
                .orElseThrow().getRegistration().getWorkerId());
        assertEquals("w-a", selectors.select("billing", "charge", options("ROUND_ROBIN"), candidates)
                .orElseThrow().getRegistration().getWorkerId());
        assertEquals("w-a", selectors.select("orders", "refund", options("ROUND_ROBIN"), candidates)
                .orElseThrow().getRegistration().getWorkerId());
    }

    @Test
    void roundRobinRemovesAbsentCreditsAndStartsNewMembersAtZero() {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> all = workers("w-a", "w-b", "w-c");
        assertEquals("w-a", select(selectors, all));
        assertEquals("w-b", select(selectors, all));

        assertEquals("w-c", select(selectors, workers("w-a", "w-c")));
        assertEquals("w-c", select(selectors, workers("w-a", "w-c")));
        assertEquals("w-a", select(selectors, workers("w-a", "w-b", "w-c")));
    }

    @Test
    void roundRobinEmptyCandidatesDoNotAdvanceTheScope() {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> candidates = workers("w-a", "w-b", "w-c");

        assertEquals("w-a", select(selectors, candidates));
        assertTrue(selectors.select("orders", "charge", options("ROUND_ROBIN"), List.of()).isEmpty());
        assertEquals("w-b", select(selectors, candidates));
    }

    @Test
    void roundRobinIsSafeAcrossConcurrentCalls() throws Exception {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> candidates = workers("w-a", "w-b", "w-c");
        int calls = 600;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(12);
        try {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < calls; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return select(selectors, candidates);
                }));
            }
            start.countDown();
            Map<String, Long> counts = results.stream().map(future -> {
                try {
                    return future.get(10, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new AssertionError(failure);
                }
            }).collect(Collectors.groupingBy(value -> value, Collectors.counting()));
            assertEquals(Map.of("w-a", 200L, "w-b", 200L, "w-c", 200L), counts);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void consistentHashHasStableKnownAssignmentsAndWrapsAtRingEnd() {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> candidates = workers("worker-a", "worker-b", "worker-c");

        assertEquals("worker-c", selectHash(selectors, "account-1", candidates));
        assertEquals("worker-b", selectHash(selectors, "account-2", candidates));
        assertEquals("worker-c", selectHash(selectors, "wrap-453", candidates));
    }

    @Test
    void consistentHashKeepsAssignmentsAcrossOrderAndCacheRestoration() {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> candidates = workers("worker-a", "worker-b", "worker-c");
        Map<String, String> before = hashAssignments(selectors, candidates, 1200);

        assertEquals(before, hashAssignments(selectors, List.of(candidates.get(2), candidates.get(0),
                candidates.get(1)), 1200));
        assertEquals(before, hashAssignments(selectors, candidates, 1200));
    }

    @Test
    void consistentHashMembershipChangesRemapOnlyKeysOwnedByChangedMembers() {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> original = workers("worker-a", "worker-b", "worker-c");
        List<RegisteredWorker> added = workers("worker-a", "worker-b", "worker-c", "worker-d");
        List<RegisteredWorker> removed = workers("worker-a", "worker-c");
        Map<String, String> before = hashAssignments(selectors, original, 2000);
        Map<String, String> after = hashAssignments(selectors, added, 2000);
        long remapped = 0;
        for (Map.Entry<String, String> entry : before.entrySet()) {
            String newOwner = after.get(entry.getKey());
            if (!entry.getValue().equals(newOwner)) {
                remapped++;
                assertEquals("worker-d", newOwner);
            }
        }

        assertTrue(remapped > 0);
        assertTrue(remapped < 1000, "Adding one worker should leave most keys on their prior owner");
        Map<String, String> withoutB = hashAssignments(selectors, removed, 2000);
        for (Map.Entry<String, String> entry : before.entrySet()) {
            if (!entry.getValue().equals(withoutB.get(entry.getKey()))) {
                assertEquals("worker-b", entry.getValue());
            }
        }
        assertEquals(before, hashAssignments(selectors, original, 2000));
    }

    @Test
    void consistentHashReturnsTheCurrentWorkerSnapshotForUnchangedMembership() {
        WorkerSelectors selectors = selectors(bound -> 0);
        List<RegisteredWorker> first = workers("worker-a", "worker-b", "worker-c");
        List<RegisteredWorker> current = List.of(
                worker("worker-a", "orders", Set.of("charge"), Map.of(), 1, 0, 2, 1, true),
                worker("worker-b", "orders", Set.of("charge"), Map.of(), 0, 1, 1, 2, true),
                worker("worker-c", "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, true));
        String expectedId = selectHash(selectors, "account-current", first);
        RegisteredWorker expectedCurrent = current.stream()
                .filter(worker -> worker.getRegistration().getWorkerId().equals(expectedId))
                .findFirst().orElseThrow();
        DispatchOptions options = new DispatchOptions("CONSISTENT_HASH", "account-current", null, List.of());

        assertSame(expectedCurrent,
                selectors.select("orders", "charge", options, current).orElseThrow());
    }

    private static WorkerSelectors selectors(IntUnaryOperator randomIndex) {
        return new WorkerSelectors(randomIndex);
    }

    private static DispatchOptions options(String strategy) {
        return new DispatchOptions(strategy, "CONSISTENT_HASH".equals(strategy) ? "account" : null,
                null, List.of());
    }

    private static ExecutorConfiguration configuration(String application, String executor) {
        return new ExecutorConfiguration(application, executor, null);
    }

    private static List<RegisteredWorker> workers(String... ids) {
        List<RegisteredWorker> result = new ArrayList<>();
        for (String id : ids) {
            result.add(worker(id, "orders", Set.of("charge"), Map.of(), 0, 0, 1, 1, true));
        }
        return result;
    }

    private static RegisteredWorker worker(String id, String application, Set<String> executors,
                                           Map<String, Set<String>> tags, int active, int queued,
                                           int maxConcurrency, int queueCapacity, boolean online) {
        WorkerRegistration registration = new WorkerRegistration(id, application, "localhost", 9000,
                executors, tags, maxConcurrency, queueCapacity);
        return new RegisteredWorker(registration, "app-id", Instant.EPOCH, active, queued,
                queueCapacity - queued, online);
    }

    private static List<String> ids(List<RegisteredWorker> workers) {
        return workers.stream().map(worker -> worker.getRegistration().getWorkerId()).toList();
    }

    private static String select(WorkerSelectors selectors, List<RegisteredWorker> candidates) {
        return selectors.select("orders", "charge", options("ROUND_ROBIN"), candidates)
                .orElseThrow().getRegistration().getWorkerId();
    }

    private static List<String> selectMany(WorkerSelectors selectors, String application, String executor,
                                           List<RegisteredWorker> candidates, int count) {
        List<String> result = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            result.add(selectors.select(application, executor, options("ROUND_ROBIN"), candidates)
                    .orElseThrow().getRegistration().getWorkerId());
        }
        return result;
    }

    private static String selectHash(WorkerSelectors selectors, String hashKey, List<RegisteredWorker> candidates) {
        DispatchOptions options = new DispatchOptions("CONSISTENT_HASH", hashKey, null, List.of());
        return selectors.select("orders", "charge", options, candidates)
                .orElseThrow().getRegistration().getWorkerId();
    }

    private static Map<String, String> hashAssignments(WorkerSelectors selectors,
                                                       List<RegisteredWorker> candidates, int count) {
        Map<String, String> result = new HashMap<>();
        for (int i = 0; i < count; i++) {
            String key = "account-" + i;
            result.put(key, selectHash(selectors, key, candidates));
        }
        return result;
    }
}
