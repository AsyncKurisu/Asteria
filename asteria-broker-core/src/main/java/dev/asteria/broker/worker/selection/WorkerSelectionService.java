package dev.asteria.broker.worker.selection;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;

import java.util.Objects;
import java.util.Optional;
import java.util.List;

/** Broker-local filter pipeline and stateful routing for ordinary task dispatch. */
public final class WorkerSelectionService {
    private final WorkerRegistry registry;
    private final WorkerSelectors selectors = new WorkerSelectors();

    public WorkerSelectionService(WorkerRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    /** Reads administrative availability for the snapshot, filters, and chooses at most one Worker. */
    public Optional<RegisteredWorker> select(ExecutorConfiguration configuration) {
        var snapshot = registry.workersSnapshot();
        var enabled = registry.enabledWorkers(snapshot.stream()
                .map(worker -> worker.getRegistration().getWorkerId()).toList());
        var candidates = WorkerFilter.filter(snapshot, configuration, enabled);
        return selectors.select(configuration.getApplicationName(), configuration.getExecutorName(),
                configuration.getDispatch(), candidates);
    }

    /** Returns the deterministic Fluxion-compatible target snapshot used by Broker broadcasts. */
    public List<String> broadcastTargetIds(ExecutorConfiguration configuration) {
        var snapshot = registry.workersSnapshot();
        var enabled = registry.enabledWorkers(snapshot.stream()
                .map(worker -> worker.getRegistration().getWorkerId()).toList());
        return WorkerFilter.broadcastCandidates(snapshot, configuration, enabled).stream()
                .map(worker -> worker.getRegistration().getWorkerId()).toList();
    }
}
