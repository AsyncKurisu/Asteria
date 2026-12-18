package dev.asteria.broker.worker.selection;

import dev.asteria.broker.worker.WorkerMetrics;
import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;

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

    /** Cold samples still use bounded exploration. Only wholly expired telemetry falls back. */
    boolean allExpired(List<RegisteredWorker> candidates, long now) {
        for (RegisteredWorker worker : candidates) {
            WorkerMetrics metrics = worker.getMetrics();
            if (metrics == null || now - metrics.getReceivedAtNanos() < settings.metricsMaxAgeNanos()) {
                return false;
            }
        }
        return true;
    }

    Optional<RegisteredWorker> select(List<RegisteredWorker> candidates, long now) {
        // Reservoir sampling keeps two distinct uniform choices after the final capacity check.
        RegisteredWorker first = null;
        RegisteredWorker second = null;
        RegisteredWorker cold = null;
        int eligible = 0;
        int coldCount = 0;
        for (RegisteredWorker worker : candidates) {
            if (!worker.isOnline() || !WorkerFilter.hasCapacity(worker)) {
                continue;
            }
            if (usableMetrics(worker, now) == null) {
                coldCount++;
                if (coldCount == 1 || randomIndex.applyAsInt(coldCount) == 0) {
                    cold = worker;
                }
            }
            eligible++;
            int slot = eligible <= 2 ? eligible - 1 : randomIndex.applyAsInt(eligible);
            if (slot == 0) {
                first = worker;
            } else if (slot == 1) {
                second = worker;
            }
        }
        if (second == null) {
            return Optional.ofNullable(first);
        }
        if (coldCount > 0 && coldCount < eligible && randomIndex.applyAsInt(EXPLORATION_INTERVAL) == 0) {
            return Optional.of(cold);
        }
        int order = Double.compare(score(first, now), score(second, now));
        if (order == 0) {
            return Optional.of(randomIndex.applyAsInt(2) == 0 ? first : second);
        }
        return Optional.of(order < 0 ? first : second);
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
        int threads = worker.getRegistration().getMaxConcurrency();
        int capacity = worker.getRegistration().getQueueCapacity();
        double active = (double) worker.getActiveCount() + worker.adaptiveLoad().outstanding();
        double overflow = Math.max(0, active - threads);
        double utilization = threads == 0 ? 0 : Math.min(1.0, active / threads);
        double queue = ratio(worker.getQueuedCount(), capacity);
        if (capacity > 0 && overflow > 0) {
            // A large physical queue must not hide a burst of additional local work.
            queue += (1 - queue) * overflow / (threads + overflow);
        }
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
