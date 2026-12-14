package dev.asteria.broker.worker.selection;

import dev.asteria.broker.worker.WorkerMetrics;
import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.IntUnaryOperator;

/** Scores already filtered, ID-sorted Workers using one Broker-local metrics time. */
final class AdaptiveWorkerSelector {
    private static final int MIN_SAMPLES = 5;
    private static final int EXPLORATION_INTERVAL = 20;
    private static final double UNKNOWN = 0.5;

    private final AdaptiveSettings settings;
    private final IntUnaryOperator randomIndex;

    AdaptiveWorkerSelector(AdaptiveSettings settings, IntUnaryOperator randomIndex) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.randomIndex = Objects.requireNonNull(randomIndex, "randomIndex");
    }

    Optional<RegisteredWorker> select(List<RegisteredWorker> candidates, long now) {
        List<RegisteredWorker> cold = new ArrayList<>();
        List<RegisteredWorker> best = new ArrayList<>();
        double lowest = Double.POSITIVE_INFINITY;
        boolean hasWarmCandidate = false;
        for (RegisteredWorker worker : candidates) {
            if (!worker.isOnline() || !WorkerFilter.hasCapacity(worker)) {
                continue;
            }
            WorkerMetrics metrics = usableMetrics(worker, now);
            if (metrics == null) {
                cold.add(worker);
            } else {
                hasWarmCandidate = true;
            }
            double score = score(worker, metrics);
            if (score < lowest) {
                lowest = score;
                best.clear();
            }
            if (score == lowest) {
                best.add(worker);
            }
        }
        if (hasWarmCandidate && !cold.isEmpty() && randomIndex.applyAsInt(EXPLORATION_INTERVAL) == 0) {
            return Optional.of(pick(cold));
        }
        return best.isEmpty() ? Optional.empty() : Optional.of(pick(best));
    }

    private RegisteredWorker pick(List<RegisteredWorker> workers) {
        return workers.size() == 1 ? workers.get(0) : workers.get(randomIndex.applyAsInt(workers.size()));
    }

    private WorkerMetrics usableMetrics(RegisteredWorker worker, long now) {
        WorkerMetrics metrics = worker.getMetrics();
        if (metrics == null || metrics.getSampleCount() < MIN_SAMPLES) {
            return null;
        }
        long age = now - metrics.getReceivedAtNanos();
        return age >= 0 && age < settings.metricsMaxAgeNanos() ? metrics : null;
    }

    double score(RegisteredWorker worker, long now) {
        return score(worker, usableMetrics(worker, now));
    }

    private double score(RegisteredWorker worker, WorkerMetrics metrics) {
        double utilization = ratio(worker.getActiveCount(), worker.getRegistration().getMaxConcurrency());
        double queue = ratio(worker.getQueuedCount(), worker.getRegistration().getQueueCapacity());
        if (metrics == null) {
            return settings.score(utilization, queue, UNKNOWN, UNKNOWN);
        }
        double latency = metrics.getEwmaLatencyMillis();
        double reference = settings.latencyReferenceMillis();
        double normalized = latency < reference ? latency / (latency + reference) : 1 / (1 + reference / latency);
        return settings.score(utilization, queue, normalized, ratio(metrics.getFailureCount(), metrics.getSampleCount()));
    }

    private static double ratio(int value, int total) {
        return total <= 0 ? 0 : Math.min(1.0, Math.max(0.0, (double) value / total));
    }
}
