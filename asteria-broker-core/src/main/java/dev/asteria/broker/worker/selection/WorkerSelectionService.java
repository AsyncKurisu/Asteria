package dev.asteria.broker.worker.selection;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;
import dev.asteria.remote.Connection;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Broker-local filter pipeline and stateful routing for ordinary task dispatch. */
public final class WorkerSelectionService {
    private final WorkerRegistry registry;
    private final WorkerSelectors selectors;
    private final AdmissionController admission;

    public WorkerSelectionService(WorkerRegistry registry) {
        this(registry, AdaptiveSettings.defaults());
    }

    public WorkerSelectionService(WorkerRegistry registry, AdaptiveSettings settings) {
        this(registry, settings, AdmissionSettings.defaults());
    }

    public WorkerSelectionService(WorkerRegistry registry, AdaptiveSettings settings,
                                  AdmissionSettings admissionSettings) {
        this.registry = Objects.requireNonNull(registry, "registry");
        selectors = new WorkerSelectors(settings, registry::metricsTimeNanos);
        admission = new AdmissionController(admissionSettings);
    }

    /** Retains the capacity filter used when admission control is disabled. */
    public Optional<RegisteredWorker> select(ExecutorConfiguration configuration) {
        var snapshot = registry.workersSnapshot();
        var candidates = WorkerFilter.filter(snapshot, configuration, enabledWorkers(snapshot));
        if (DispatchOptions.ADAPTIVE.equals(configuration.getDispatch().getLoadBalanceType())) {
            candidates = candidates.stream().filter(worker -> registry.connectionFor(worker).isPresent()).toList();
        }
        return selectors.select(configuration.getApplicationName(), configuration.getExecutorName(),
                configuration.getDispatch(), candidates);
    }

    /** Distinguishes temporary capacity limits from the absence of a business-eligible Worker. */
    public Selection selectForDispatch(ExecutorConfiguration configuration, String fixedTargetWorkerId) {
        var snapshot = registry.workersSnapshot();
        var eligible = WorkerFilter.businessCandidates(snapshot, configuration, enabledWorkers(snapshot));
        String target = fixedTargetWorkerId;
        if (target == null && DispatchOptions.APPOINT.equals(configuration.getDispatch().getLoadBalanceType())) {
            target = configuration.getDispatch().getWorkerId();
        }
        if (target != null) {
            String targetWorkerId = target;
            eligible = eligible.stream().filter(worker -> targetWorkerId.equals(worker.getRegistration().getWorkerId()))
                    .toList();
        }
        if (eligible.isEmpty()) {
            return Selection.noEligibleWorker();
        }

        long now = registry.metricsTimeNanos();
        boolean measuredOverload = false;
        List<RegisteredWorker> admissible = new ArrayList<>();
        for (RegisteredWorker worker : eligible) {
            switch (admission.assess(worker, now)) {
                case ADMISSIBLE -> admissible.add(worker);
                case OVERLOADED -> measuredOverload = true;
                case UNAVAILABLE -> { }
            }
        }
        if (admissible.isEmpty()) {
            return new Selection(Outcome.DELAY, null, measuredOverload
                    ? DelayReason.TEMPORARILY_OVERLOADED : DelayReason.CAPACITY_SNAPSHOT_UNAVAILABLE);
        }
        if (fixedTargetWorkerId != null) {
            return new Selection(Outcome.ADMIT, admissible.get(0), null);
        }
        return selectors.select(configuration.getApplicationName(), configuration.getExecutorName(),
                        configuration.getDispatch(), admissible)
                .map(worker -> new Selection(Outcome.ADMIT, worker, null)).orElseGet(Selection::noEligibleWorker);
    }

    /** Rechecks current capacity and registration before the dispatch transaction creates an Attempt. */
    public Optional<Connection> connectionForAdmission(RegisteredWorker worker) {
        return registry.connectionFor(worker, current -> admission.assess(current, registry.metricsTimeNanos())
                == AdmissionController.Capacity.ADMISSIBLE);
    }

    /** Returns the deterministic Fluxion-compatible target snapshot used by Broker broadcasts. */
    public List<String> broadcastTargetIds(ExecutorConfiguration configuration) {
        var snapshot = registry.workersSnapshot();
        return WorkerFilter.broadcastCandidates(snapshot, configuration, enabledWorkers(snapshot)).stream()
                .map(worker -> worker.getRegistration().getWorkerId()).toList();
    }

    private Map<String, Boolean> enabledWorkers(List<RegisteredWorker> snapshot) {
        return registry.enabledWorkers(snapshot.stream().map(worker -> worker.getRegistration().getWorkerId()).toList());
    }

    public enum Outcome {
        ADMIT, DELAY, REJECT, NO_ELIGIBLE_WORKER
    }

    public enum DelayReason {
        TEMPORARILY_OVERLOADED, CAPACITY_SNAPSHOT_UNAVAILABLE
    }

    public static final class Selection {
        private final Outcome outcome;
        private final RegisteredWorker worker;
        private final DelayReason delayReason;

        private Selection(Outcome outcome, RegisteredWorker worker, DelayReason delayReason) {
            this.outcome = outcome;
            this.worker = worker;
            this.delayReason = delayReason;
        }

        private static Selection noEligibleWorker() {
            return new Selection(Outcome.NO_ELIGIBLE_WORKER, null, null);
        }

        public Outcome getOutcome() {
            return outcome;
        }

        public RegisteredWorker getWorker() {
            return worker;
        }

        public DelayReason getDelayReason() {
            return delayReason;
        }
    }
}
