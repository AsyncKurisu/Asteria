package dev.asteria.broker.worker.selection;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Applies the dispatch eligibility rules to a broker's registered Worker snapshot. */
public final class WorkerFilter {
    private WorkerFilter() {
    }

    /**
     * Returns online, enabled Workers matching the executor and configured tags that have capacity.
     * Results are sorted by Worker ID so callers receive deterministic candidate order.
     */
    public static List<RegisteredWorker> filter(List<RegisteredWorker> workers,
                                                ExecutorConfiguration configuration,
                                                Map<String, Boolean> enabled) {
        return candidates(workers, configuration, enabled, true);
    }

    /** Broadcast matches Fluxion's worker query and intentionally skips capacity filtering. */
    public static List<RegisteredWorker> broadcastCandidates(List<RegisteredWorker> workers,
                                                              ExecutorConfiguration configuration,
                                                              Map<String, Boolean> enabled) {
        return businessCandidates(workers, configuration, enabled);
    }

    static List<RegisteredWorker> businessCandidates(List<RegisteredWorker> workers,
                                                     ExecutorConfiguration configuration,
                                                     Map<String, Boolean> enabled) {
        return candidates(workers, configuration, enabled, false);
    }

    private static List<RegisteredWorker> candidates(List<RegisteredWorker> workers,
                                                      ExecutorConfiguration configuration,
                                                      Map<String, Boolean> enabled,
                                                      boolean checkCapacity) {
        Objects.requireNonNull(configuration, "configuration");
        Objects.requireNonNull(enabled, "enabled");
        if (workers == null || workers.isEmpty()) {
            return List.of();
        }

        String applicationName = configuration.getApplicationName();
        String executorName = configuration.getExecutorName();
        var tagPredicate = configuration.getDispatch().prepareTagPredicates();
        return workers.stream()
                .filter(Objects::nonNull)
                .filter(worker -> applicationName.equals(worker.getRegistration().getApplicationName()))
                .filter(RegisteredWorker::isOnline)
                .filter(worker -> enabled.getOrDefault(worker.getRegistration().getWorkerId(), false))
                .filter(worker -> worker.getRegistration().getExecutorNames().contains(executorName))
                .filter(worker -> tagPredicate.test(worker.getRegistration().getTags()))
                .filter(worker -> !checkCapacity || hasCapacity(worker))
                .sorted(Comparator.comparing(worker -> worker.getRegistration().getWorkerId()))
                .toList();
    }

    static boolean hasCapacity(RegisteredWorker worker) {
        int concurrency = worker.getRegistration().getMaxConcurrency();
        return concurrency > 0 && (worker.getActiveCount() < concurrency
                || worker.getQueuedCount() < worker.getRegistration().getQueueCapacity());
    }
}
