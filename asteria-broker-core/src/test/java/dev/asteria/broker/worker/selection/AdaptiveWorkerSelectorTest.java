package dev.asteria.broker.worker.selection;

import dev.asteria.broker.worker.WorkerMetrics;
import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;
import dev.asteria.common.json.Json;
import dev.asteria.storage.WorkerRegistration;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class AdaptiveWorkerSelectorTest {
    private static final Duration REFERENCE = Duration.ofSeconds(1);
    private static final Duration MAX_AGE = Duration.ofSeconds(9);

    @Test
    void whollyExpiredMetricsRotateAcrossRemainingEligibleWorkers() {
        var selector = new WorkerSelectors(bound -> 0, AdaptiveSettings.defaults(), MAX_AGE::toNanos);
        var a = worker("a", 1, 0, samples(10, 0, 1000));
        var b = worker("b", 0, 0, samples(10, 0, 1));
        var full = worker("c", 4, 4, samples(10, 0, 1));
        var options = new DispatchOptions(DispatchOptions.ADAPTIVE, null, null, List.of());
        var pool = List.of(b, full, a);
        assertSame(a, selector.select("app", "orders", options, pool).orElseThrow());
        assertSame(b, selector.select("app", "orders", options, pool).orElseThrow());
        assertSame(b, selector.select("app", "orders", options, List.of(full, b)).orElseThrow());
        assertTrue(selector.select("app", "orders", options, List.of(full)).isEmpty());
    }

    @Test
    void scoresTwoDistinctEligibleSamplesInsteadOfAlwaysChoosingTheGlobalMinimum() {
        var best = worker("a", 0, 0, samples(5, 0, 10));
        var middle = worker("b", 1, 0, samples(5, 0, 10));
        var third = worker("c", 2, 0, samples(5, 0, 10));
        var full = worker("d", 4, 4, samples(5, 0, 10));
        var candidates = List.of(best, middle, third, full);
        for (int slot = 0; slot < 3; slot++) {
            int index = slot;
            var selector = new AdaptiveWorkerSelector(AdaptiveSettings.defaults(), bound -> {
                assertEquals(3, bound);
                return index;
            });
            assertSame(slot == 0 ? middle : best, selector.select(candidates, 0).orElseThrow());
        }
        assertSame(third, new AdaptiveWorkerSelector(AdaptiveSettings.defaults(), bound -> 0)
                .select(List.of(full, third), 0).orElseThrow());
    }

    @Test
    void localBurstChangesRankingWithoutChangingAdmissionCapacity() {
        var selector = new AdaptiveWorkerSelector(AdaptiveSettings.defaults(), bound -> 0);
        var first = worker("a", 4, 0, samples(5, 0, 10));
        var second = worker("b", 4, 0, samples(5, 0, 10));
        assertWins(selector, first, second);
        first.adaptiveLoad().begin();
        assertEquals(0.30 / 5, selector.score(first, 0) - selector.score(second, 0), 1e-12);
        first.adaptiveLoad().sending("task", "1");
        assertWins(selector, second, first);
        assertSame(first, selector.select(List.of(first), 0).orElseThrow());
        first.adaptiveLoad().finish("task", "1");
        assertWins(selector, first, second);
    }

    @Test
    void eachWeightedSignalAffectsRanking() {
        AdaptiveWorkerSelector selector = new AdaptiveWorkerSelector(AdaptiveSettings.defaults(), bound -> bound - 1);
        RegisteredWorker baseline = worker("z", 1, 1, samples(5, 1, 1000));

        assertWins(selector, baseline, worker("a", 2, 1, samples(5, 1, 1000)));
        assertWins(selector, baseline, worker("a", 1, 2, samples(5, 1, 1000)));
        assertWins(selector, baseline, worker("a", 1, 1, samples(5, 1, 2000)));
        assertWins(selector, baseline, worker("a", 1, 1, samples(5, 3, 1000)));
        assertEquals(0.35 / 4 + 0.30 / 4 + 0.25 / 2 + 0.10 / 5,
                selector.score(baseline, 0), 1e-12);
    }

    @Test
    void usesNeutralScoresWithoutEnoughFreshSamplesAndExploresOnlyEligibleNodes() {
        AdaptiveSettings settings = AdaptiveSettings.defaults();
        RegisteredWorker warm = worker("warm", 0, 0, samples(5, 0, 10));
        RegisteredWorker cold = worker("cold", 0, 0, samples(4, 0, 0));
        RegisteredWorker missing = worker("missing", 0, 0, null);
        RegisteredWorker full = worker("full", 4, 4, null);
        AdaptiveWorkerSelector exploit = new AdaptiveWorkerSelector(settings, bound -> bound - 1);
        AdaptiveWorkerSelector explore = new AdaptiveWorkerSelector(settings, bound -> 0);

        assertSame(warm, exploit.select(List.of(cold, warm), 0).orElseThrow());
        assertSame(cold, explore.select(List.of(warm, cold), 0).orElseThrow());
        assertSame(warm, explore.select(List.of(warm, full), 0).orElseThrow());
        assertEquals(exploit.score(cold, 0), exploit.score(missing, 0));
        assertEquals(exploit.score(missing, 0), exploit.score(warm, MAX_AGE.toNanos()));
        assertTrue(exploit.score(warm, MAX_AGE.toNanos() - 1) < exploit.score(warm, MAX_AGE.toNanos()));
    }

    @Test
    void tiesUseSortedIdsAndAZeroQueueUsesNoQueuePenalty() {
        WorkerSelectors selector = new WorkerSelectors(bound -> 0, AdaptiveSettings.defaults(), () -> 0);
        RegisteredWorker b = worker("b", 0, 0, null);
        RegisteredWorker a = worker("a", 0, 0, null);
        DispatchOptions adaptive = new DispatchOptions(DispatchOptions.ADAPTIVE, null, null, List.of());
        assertSame(a, selector.select("app", "orders", adaptive, List.of(b, a)).orElseThrow());
        RegisteredWorker noQueue = worker("no-queue", 0, 0, 0, null);
        AdaptiveWorkerSelector scores = new AdaptiveWorkerSelector(AdaptiveSettings.defaults(), bound -> 0);
        assertEquals(scores.score(a, 0), scores.score(noQueue, 0));
        assertTrue(selector.select("app", "orders", adaptive, List.of(worker("full", 4, 0, 0, null))).isEmpty());
    }

    @Test
    void validatesWeightsAndNormalizesExtremeFiniteValues() {
        AdaptiveSettings settings = new AdaptiveSettings(Double.MAX_VALUE, Double.MAX_VALUE, 0, 0,
                REFERENCE, MAX_AGE);
        AdaptiveWorkerSelector selector = new AdaptiveWorkerSelector(settings, bound -> 0);
        assertEquals(0.25, selector.score(worker("half-active", 2, 0, null), 0));
        assertThrows(IllegalArgumentException.class,
                () -> new AdaptiveSettings(0, 0, 0, 0, REFERENCE, MAX_AGE));
        assertThrows(IllegalArgumentException.class,
                () -> new AdaptiveSettings(-1, 0, 0, 1, REFERENCE, MAX_AGE));
        assertThrows(IllegalArgumentException.class,
                () -> new AdaptiveSettings(Double.NaN, 0, 0, 1, REFERENCE, MAX_AGE));
        assertThrows(IllegalArgumentException.class,
                () -> new AdaptiveSettings(1, 0, 0, 0, Duration.ZERO, MAX_AGE));
        assertThrows(IllegalArgumentException.class,
                () -> new AdaptiveSettings(1, 0, 0, 0, REFERENCE, Duration.ofSeconds(Long.MAX_VALUE)));
    }

    @Test
    void adaptiveUsesExistingStrategyEntryPointWithoutChangingDefault() {
        DispatchOptions adaptive = Json.read("{\"loadBalanceType\":\"ADAPTIVE\"}", DispatchOptions.class);
        assertDoesNotThrow(adaptive::validate);
        WorkerSelectors selectors = new WorkerSelectors(bound -> bound - 1, AdaptiveSettings.defaults(), () -> 0);
        RegisteredWorker slow = worker("z", 0, 0, samples(5, 0, 2000));
        RegisteredWorker fast = worker("a", 0, 0, samples(5, 0, 10));
        assertSame(fast, selectors.select("app", "orders", adaptive, List.of(slow, fast)).orElseThrow());
        assertSame(slow, selectors.select("app", "orders", DispatchOptions.random(), List.of(slow, fast)).orElseThrow());
    }

    private static void assertWins(AdaptiveWorkerSelector selector, RegisteredWorker winner, RegisteredWorker other) {
        assertSame(winner, selector.select(List.of(winner, other), 0).orElseThrow());
    }

    private static WorkerMetrics samples(int count, int failures, long latency) {
        return WorkerMetrics.parse(Json.tree(Map.of("sequence", 1, "sampleCount", count,
                "failureCount", failures, "ewmaLatencyMillis", latency)), 0);
    }

    private static RegisteredWorker worker(String id, int active, int queued, WorkerMetrics metrics) {
        return worker(id, active, queued, 4, metrics);
    }

    private static RegisteredWorker worker(String id, int active, int queued, int queueCapacity, WorkerMetrics metrics) {
        WorkerRegistration registration = new WorkerRegistration(id, "app", "localhost", 0, Set.of("orders"),
                Map.of(), 4, queueCapacity);
        return new RegisteredWorker(registration, "app-id", Instant.EPOCH, active, queued, queueCapacity - queued,
                true, metrics);
    }
}
