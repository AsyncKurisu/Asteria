package dev.asteria.server;

import dev.asteria.broker.task.AdmissionMetrics;
import dev.asteria.storage.DelayedBacklogFullException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;
import java.util.NoSuchElementException;

/** HTTP status mapping for Trigger and Worker management endpoints. */
@RestControllerAdvice(assignableTypes = {TriggerController.class, WorkerController.class, WorkflowController.class,
        ClusterController.class, TaskController.class})
public final class TriggerErrors {
    private final AdmissionMetrics metrics;

    public TriggerErrors(AdmissionMetrics metrics) {
        this.metrics = metrics;
    }

    @ExceptionHandler(DelayedBacklogFullException.class)
    public ResponseEntity<Map<String, Object>> backlogFull(DelayedBacklogFullException failure) {
        metrics.backlogRequestRejected();
        return ResponseEntity.status(429).header("Retry-After", "1").body(Map.of(
                "reason", failure.getReason().name(), "bucketId", failure.getBucketId(),
                "retryable", true, "message", failure.getMessage()));
    }

    @ExceptionHandler(BrokerRoutingException.class)
    public ResponseEntity<Map<String, Object>> brokerRouting(BrokerRoutingException failure) {
        Map<String, Object> body = new java.util.LinkedHashMap<>();
        body.put("message", failure.getMessage());
        body.put("ownerBrokerId", failure.getBrokerId());
        body.put("ownerHttpAddress", failure.getHttpAddress());
        return ResponseEntity.status(409).body(body);
    }
    @ExceptionHandler(org.springframework.dao.DataAccessException.class)
    public ResponseEntity<Map<String, String>> databaseUnavailable(org.springframework.dao.DataAccessException failure) {
        return ResponseEntity.status(503).body(Map.of("message", "Database unavailable"));
    }

    @ExceptionHandler({org.springframework.transaction.CannotCreateTransactionException.class,
            org.springframework.transaction.TransactionSystemException.class})
    public ResponseEntity<Map<String, String>> transactionUnavailable(RuntimeException failure) {
        return ResponseEntity.status(503).body(Map.of("message", "Database transaction unavailable; outcome may be uncertain"));
    }
    @ExceptionHandler(dev.asteria.storage.BucketOwnershipException.class)
    public ResponseEntity<Map<String, Object>> ownership(dev.asteria.storage.BucketOwnershipException failure) {
        Map<String, Object> body = new java.util.LinkedHashMap<>();
        body.put("message", failure.getMessage());
        body.put("bucketId", failure.getBucketId());
        body.put("ownerBrokerId", failure.getOwnerBrokerId());
        body.put("ownerHttpAddress", failure.getOwnerHttpAddress());
        body.put("epoch", failure.getEpoch());
        body.put("leaseExpireAt", failure.getLeaseExpireAt());
        body.put("state", failure.getState());
        body.put("valid", failure.getValid());
        return ResponseEntity.status(409).body(body);
    }
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> invalid(IllegalArgumentException failure) {
        return ResponseEntity.badRequest().body(Map.of("message", failure.getMessage()));
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<Map<String, String>> missing(NoSuchElementException failure) {
        return ResponseEntity.status(404).body(Map.of("message", failure.getMessage()));
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<Map<String, String>> conflict(IllegalStateException failure) {
        return ResponseEntity.status(409).body(Map.of("message", failure.getMessage()));
    }
}
