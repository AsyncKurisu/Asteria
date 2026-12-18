package dev.asteria.broker.worker.selection;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.common.metrics.ExperimentTrace;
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
    private final AdaptiveSettings settings;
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
        this.settings = settings;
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
        return selectForDispatch(configuration, fixedTargetWorkerId, null, null);
    }

    public Selection selectForDispatch(ExecutorConfiguration configuration, String fixedTargetWorkerId,
                                       ExperimentTrace trace, String runId) {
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
        boolean observe = trace != null && trace.routing();
        long start = observe ? System.nanoTime() : 0;
        var selected = selectors.select(configuration.getApplicationName(), configuration.getExecutorName(),
                configuration.getDispatch(), admissible);
        if (observe) {
            long elapsed = System.nanoTime() - start;
            int expired = 0;
            int cold = 0;
            for (var worker : admissible) {
                var metrics = worker.getMetrics();
                if (metrics == null || metrics.getSampleCount() < 5) {
                    cold++;
                } else if (now - metrics.getReceivedAtNanos() >= settings.metricsMaxAgeNanos()) {
                    expired++;
                }
            }
            trace.emit("route", start, runId, configuration.getDispatch().getLoadBalanceType(), elapsed,
                    admissible.size(), cold, expired,
                    selected.map(worker -> worker.getRegistration().getWorkerId()).orElse(""),
                    selected.map(worker -> worker.adaptiveLoad().outstanding()).orElse(0));
        }
        return selected.map(worker -> new Selection(Outcome.ADMIT, worker, null)).orElseGet(Selection::noEligibleWorker);
    }

    /** In prefetch mode a successful recheck also starts one local estimate, owned by Dispatch. */
    public Optional<Connection> connectionForAdmission(RegisteredWorker worker) {
        return registry.connectionFor(worker, current -> admission.admit(current, registry.metricsTimeNanos()));
    }

    /** Aggregate pacing hint only. The eventual dispatch still checks tags, targets and live capacity. */
    public int delayedReleaseLimit(int limit) {
        var workers = registry.onlineWorkers();
        long now = registry.metricsTimeNanos();
        int total = 0;
        for (var worker : workers) {
            total += Math.min(limit - total, admission.releaseHint(worker, now));
            if (total == limit) {
                break;
            }
        }
        return total;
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
