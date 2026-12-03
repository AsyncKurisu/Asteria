package dev.asteria.server;

import dev.asteria.storage.BrokerData;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.BucketTransferData;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.BucketWriteGuard;
import dev.asteria.broker.cluster.BucketLeaseManager;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Read-only cluster views and explicit, cooperative Bucket handoff requests. */
@RestController
@RequestMapping("/api/v1")
public final class ClusterController {
    private final JdbcBucketStore buckets;
    private final BrokerRuntime runtime;
    private final BrokerSession session;
    private final BucketLeaseManager manager;
    private final BucketWriteGuard guard;
    private final dev.asteria.storage.JdbcRebalanceStore rebalance;
    private final org.springframework.jdbc.core.JdbcTemplate jdbc;

    public ClusterController(JdbcBucketStore buckets, BrokerRuntime runtime, BrokerSession session,
                             BucketLeaseManager manager, javax.sql.DataSource source,
                             dev.asteria.storage.JdbcRebalanceStore rebalance) {
        this.buckets = buckets;
        this.runtime = runtime;
        this.session = session;
        this.manager = manager;
        this.guard = new BucketWriteGuard(source, session, manager);
        this.rebalance = rebalance;
        this.jdbc = new org.springframework.jdbc.core.JdbcTemplate(source);
        this.jdbc.setQueryTimeout(5);
    }

    @GetMapping("/brokers")
    public List<Map<String, Object>> brokers() {
        return jdbc.query("SELECT m.*, (SELECT COUNT(*) FROM ast_buckets b WHERE b.owner_broker_id=m.id) owned_count, "
                        + "(SELECT COUNT(*) FROM ast_brokers t WHERE t.id<>m.id AND t.status='ONLINE' "
                        + "AND t.rebalance_ready=TRUE AND t.drain_requested=FALSE AND t.instance_id IS NOT NULL "
                        + "AND t.heartbeat_at_ms>=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)-10000) eligible_count, "
                        + "(SELECT i.blocked_reason FROM ast_rebalance_intents i WHERE i.source_broker_id=m.id "
                        + "AND i.source_instance_id=m.instance_id AND i.layout_key=(SELECT layout_key FROM ast_rebalance_control WHERE id=1) "
                        + "AND i.status='FAILED' AND i.blocked_reason IS NOT NULL ORDER BY i.updated_at_ms DESC LIMIT 1) failure_reason, "
                        + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) db_now FROM ast_brokers m ORDER BY m.id",
                (row, index) -> {
                    Map<String, Object> view = new java.util.LinkedHashMap<>();
                    String id = row.getString("id");
                    boolean local = session.getBrokerId().equals(id) && session.getInstanceId().equals(row.getString("instance_id"));
                    boolean retiring = row.getBoolean("drain_requested");
                    int owned = row.getInt("owned_count");
                    boolean idle = local && runtime.localActivityIdle();
                    String reason = retiring && owned > 0 && row.getInt("eligible_count") == 0
                            ? "NO_ELIGIBLE_TARGET" : row.getString("failure_reason");
                    long heartbeat = row.getLong("heartbeat_at_ms");
                    view.put("id", id);
                    view.put("httpAddress", row.getString("http_address"));
                    view.put("status", "ONLINE".equals(row.getString("status")) && heartbeat >= row.getLong("db_now") - 10000 ? "ONLINE" : "OFFLINE");
                    view.put("heartbeatAt", Instant.ofEpochMilli(heartbeat));
                    view.put("instanceId", row.getString("instance_id"));
                    view.put("failoverReady", row.getBoolean("failover_ready"));
                    view.put("rebalanceReady", row.getBoolean("rebalance_ready"));
                    view.put("drainRequested", retiring);
                    long requested = row.getLong("drain_requested_at_ms");
                    view.put("drainRequestedAt", row.wasNull() ? null : Instant.ofEpochMilli(requested));
                    view.put("remainingBuckets", owned);
                    view.put("localIdle", local ? idle : null);
                    view.put("retirementStatus", !retiring ? "ACTIVE" : local && owned == 0 && idle ? "DRAINED"
                            : reason != null ? "BLOCKED" : "DRAINING");
                    view.put("blockedReason", retiring ? reason : null);
                    return view;
                });
    }

    @GetMapping("/rebalance")
    public Map<String, Object> rebalance() {
        Map<String, Object> view = new java.util.LinkedHashMap<>(jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1"));
        view.put("intents", rebalance.intents());
        return view;
    }

    @PostMapping("/brokers/{id}/drain")
    public ResponseEntity<Void> drain(@PathVariable("id") String id) {
        requireLocal(id);
        rebalance.requestDrain(session);
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/brokers/{id}/drain/cancel")
    public ResponseEntity<Void> cancelDrain(@PathVariable("id") String id) {
        requireLocal(id);
        runtime.cancelRetirement();
        return ResponseEntity.accepted().build();
    }

    private void requireLocal(String id) {
        if (!session.getBrokerId().equals(id)) {
            List<String> addresses = jdbc.query("SELECT http_address FROM ast_brokers WHERE id=?",
                    (row, index) -> row.getString(1), id);
            if (addresses.isEmpty()) {
                throw new java.util.NoSuchElementException("Broker " + id);
            }
            throw new BrokerRoutingException(id, addresses.get(0));
        }
        if (!runtime.isReady()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "Broker is not ready");
        }
    }

    @GetMapping("/buckets")
    public List<BucketData> buckets() {
        return buckets.buckets();
    }

    @PostMapping("/bucket-transfers")
    public ResponseEntity<BucketTransferData> request(@RequestBody TransferRequest request) {
        if (!runtime.isReady()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "Broker is not ready");
        }
        if (request.bucketId == null) {
            throw new IllegalArgumentException("bucketId required");
        }
        try {
            return ResponseEntity.accepted().body(buckets.requestTransfer(request.bucketId,
                    request.targetBrokerId, Instant.now(), guard.requireScope(request.bucketId, true), session, manager));
        } catch (dev.asteria.storage.BrokerFencedException fenced) {
            throw guard.ownershipException(request.bucketId);
        }
    }

    @GetMapping("/bucket-transfers/{id}")
    public BucketTransferData transfer(@PathVariable("id") String id) {
        return buckets.getTransfer(id);
    }

    @PostMapping("/bucket-transfers/{id}/cancel")
    public BucketTransferData cancel(@PathVariable("id") String id) {
        if (!runtime.isReady()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "Broker is not ready");
        }
        BucketTransferData transfer = buckets.getTransfer(id);
        try {
            return buckets.cancelTransfer(id, Instant.now(), guard.requireScope(transfer.getBucketId(), false),
                    session, manager);
        } catch (dev.asteria.storage.BrokerFencedException fenced) {
            throw guard.ownershipException(transfer.getBucketId());
        }
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Boolean>> health() {
        boolean ready = runtime.isReady();
        return ResponseEntity.status(ready ? 200 : 503).body(Map.of("ready", ready));
    }

    public static final class TransferRequest {
        private Integer bucketId;
        private String targetBrokerId;

        public Integer getBucketId() {
            return bucketId;
        }

        public void setBucketId(Integer bucketId) {
            this.bucketId = bucketId;
        }

        public String getTargetBrokerId() {
            return targetBrokerId;
        }

        public void setTargetBrokerId(String targetBrokerId) {
            this.targetBrokerId = targetBrokerId;
        }
    }
}
