package dev.asteria.broker.task;

import dev.asteria.common.metrics.Telemetry;
import dev.asteria.storage.TaskTransitionResult;

import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** Process-local counts of Broker admission decisions and observed Worker outcomes. */
public final class AdmissionMetrics {
    private final LongAdder admitted = new LongAdder();
    private final LongAdder delayed = new LongAdder();
    private final LongAdder rejected = new LongAdder();
    private final LongAdder entryRejected = new LongAdder();

    private final LongAdder workerRejections = new LongAdder();
    private final LongAdder businessRetries = new LongAdder();
    private Telemetry telemetry = Telemetry.OFF;

    void bind(Telemetry telemetry) {
        this.telemetry = telemetry;
        telemetry.counter("admission.admitted", admitted);
        telemetry.counter("admission.delayed", delayed);
        telemetry.counter("admission.rejected", rejected, "reason", "terminal");
        telemetry.counter("admission.rejected", entryRejected, "reason", "entry");
    }

    private long totalRejected() {
        return rejected.sum() + entryRejected.sum();
    }

    void attemptAdmitted() {
        admitted.increment();
    }

    void capacityTransition(TaskTransitionResult result) {
        if (result.isApplied() && result.getTask() != null) {
            if ("DELAYED".equals(result.getTask().getStatus())) {
                delayed.increment();
            } else if (result.getTask().getRejectionReason() != null) {
                rejected.increment();
            }
        }
    }

    /** Records a request rejected by the durable backlog gate before API admission. */
    public void backlogRequestRejected() {
        entryRejected.increment();
        if (telemetry.logging()) {
            telemetry.event("admission_rejected", "reason", "entry");
        }
    }

    void workerCapacityRejected() {
        workerRejections.increment();
    }

    void businessFailureRetried() {
        businessRetries.increment();
    }

    public Map<String, Long> snapshot() {
        return Map.of("admission_admitted", admitted.sum(), "admission_delayed", delayed.sum(),
                "admission_rejected", totalRejected(), "worker_capacity_rejection", workerRejections.sum(),
                "retry_due_to_business_failure", businessRetries.sum());
    }

    void log(Long delayedTaskCount) {
        System.getLogger(AdmissionMetrics.class.getName()).log(System.Logger.Level.INFO,
                "role=broker admission_admitted={0} admission_delayed={1} admission_rejected={2}"
                        + " worker_capacity_rejection={3} delayed_task_count={4} retry_due_to_business_failure={5}",
                Long.toString(admitted.sum()), Long.toString(delayed.sum()), Long.toString(totalRejected()),
                Long.toString(workerRejections.sum()), delayedTaskCount == null ? "unavailable" : delayedTaskCount.toString(),
                Long.toString(businessRetries.sum()));
    }
}
