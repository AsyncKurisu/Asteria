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

    Capacity assess(RegisteredWorker worker, long nowNanos) {
        if (worker.isCapacitySuppressed()) {
            return Capacity.OVERLOADED;
        }
        if (!worker.hasFreshCapacity(nowNanos, settings.capacityMaxAgeNanos())) {
            return Capacity.UNAVAILABLE;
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
