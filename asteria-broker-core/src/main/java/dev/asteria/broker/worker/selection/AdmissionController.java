package dev.asteria.broker.worker.selection;

import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;

import java.util.Objects;

/** Evaluates capacity for an already business-eligible Worker. */
final class AdmissionController {
    enum Capacity {
        ADMISSIBLE, OVERLOADED, UNAVAILABLE
    }

    private final AdmissionSettings settings;

    AdmissionController(AdmissionSettings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
    }

    // Called under the registry's existing live-generation check. No IO or DB work here.
    boolean admit(RegisteredWorker worker, long nowNanos) {
        if (assess(worker, nowNanos) != Capacity.ADMISSIBLE) {
            return false;
        }
        if (settings.isPrefetchEnabled()) {
            worker.adaptiveLoad().begin();
        }
        return true;
    }

    int releaseHint(RegisteredWorker worker, long nowNanos) {
        if (worker.isCapacitySuppressed() || !worker.hasFreshCapacity(nowNanos, settings.capacityMaxAgeNanos())) {
            return 0;
        }
        return slots(worker);
    }

    private int slots(RegisteredWorker worker) {
        var registration = worker.getRegistration();
        int threads = registration.getMaxConcurrency();
        int queue = registration.getQueueCapacity();
        int runningLimit = (int) Math.ceil(threads * settings.maxRunningUtilization());
        int queueLimit = (int) Math.ceil(queue * settings.maxQueueUtilization());
        if (queue > 0 && worker.getQueuedCount() >= queueLimit) {
            return 0;
        }
        // A deliberately lower running limit still reserves spare threads.
        int target = runningLimit == threads ? Math.min(queueLimit, settings.targetQueuedTasks()) : 0;
        long headroom = (long) runningLimit + target - worker.getActiveCount() - worker.getQueuedCount();
        return worker.adaptiveLoad().remaining(headroom);
    }

    Capacity assess(RegisteredWorker worker, long nowNanos) {
        if (worker.isCapacitySuppressed()) {
            return Capacity.OVERLOADED;
        }
        if (!worker.hasFreshCapacity(nowNanos, settings.capacityMaxAgeNanos())) {
            return Capacity.UNAVAILABLE;
        }
        if (settings.isPrefetchEnabled()) {
            return slots(worker) > 0 ? Capacity.ADMISSIBLE : Capacity.OVERLOADED;
        }
        var registration = worker.getRegistration();
        int maxConcurrency = registration.getMaxConcurrency();
        int queueCapacity = registration.getQueueCapacity();
        int freeRunning = maxConcurrency - worker.getActiveCount();
        int freeQueue = worker.getAvailableQueueSlots();
        double runningUtilization = (double) worker.getActiveCount() / maxConcurrency;
        double queueUtilization = queueCapacity == 0 ? 0 : (double) worker.getQueuedCount() / queueCapacity;
        return (freeRunning > 0 || freeQueue > 0)
                && runningUtilization < settings.maxRunningUtilization()
                && queueUtilization < settings.maxQueueUtilization()
                ? Capacity.ADMISSIBLE : Capacity.OVERLOADED;
    }
}
