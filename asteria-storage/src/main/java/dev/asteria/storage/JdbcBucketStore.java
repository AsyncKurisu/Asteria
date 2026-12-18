package dev.asteria.storage;

import dev.asteria.common.metrics.Telemetry;
import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.Duration;
import java.util.*;
import java.util.function.IntPredicate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Durable Bucket ownership and explicitly requested, source-driven handoff. */
public final class JdbcBucketStore {
    private final DataSource source;
    private final JdbcTemplate jdbc;
    private final Telemetry telemetry;
    private final TransactionTemplate transactions;
    private final long bucketLeaseMillis;
    private final RebalanceMigrationPolicy migrationPolicy;
    private final java.util.concurrent.ConcurrentHashMap<String, Integer> transferCursors = new java.util.concurrent.ConcurrentHashMap<>();

    public JdbcBucketStore(DataSource source) {
        this(source, Duration.ofSeconds(30));
    }

    /** Configures the lease granted to the target of a completed handoff. */
    public JdbcBucketStore(DataSource source, Duration bucketLeaseDuration) {
        this(source, bucketLeaseDuration, new RebalanceMigrationPolicy());
    }

    /** Configures source-side migration limits independently of execution retry policy. */
    public JdbcBucketStore(DataSource source, Duration bucketLeaseDuration, RebalanceMigrationPolicy migrationPolicy) {
        this(source, bucketLeaseDuration, migrationPolicy, Telemetry.OFF);
    }

    public JdbcBucketStore(DataSource source, Duration bucketLeaseDuration, RebalanceMigrationPolicy migrationPolicy,
                           Telemetry telemetry) {
        this.telemetry = telemetry;
        this.source = Objects.requireNonNull(source, "DataSource required");
        this.migrationPolicy = Objects.requireNonNull(migrationPolicy, "Migration policy required");
        Objects.requireNonNull(bucketLeaseDuration, "Bucket lease duration required");
        try {
            bucketLeaseMillis = bucketLeaseDuration.toMillis();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Bucket lease duration exceeds millisecond range", overflow);
        }
        if (bucketLeaseMillis <= 0) {
            throw new IllegalArgumentException("Bucket lease duration must be at least one millisecond");
        }
        jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(5);
        transactions = new TransactionTemplate(new DataSourceTransactionManager(source));
        transactions.setTimeout(10);
        // Re-read committed execution after waiting for a root creator's Bucket SHARE lock.
        transactions.setIsolationLevel(org.springframework.transaction.TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    static void validateId(String id) {
        if (id == null || id.isBlank() || !id.equals(id.strip()) || id.length() > 128) {
            throw new IllegalArgumentException("Broker ID must be nonblank, unpadded and at most 128 characters");
        }
    }

    /** Initializes once using sorted distinct IDs; existing ownership is never reassigned. */
    public void initialize(int count, List<String> initialIds) {
        initializeInternal(count, initialIds, null, null);
    }

    public void initializeForSession(int count, List<String> initialIds, BrokerSession session) {
        initializeForSession(count, initialIds, session, null);
    }

    /** Binds the cluster delay limit during production initialization, before work can be admitted. */
    public void initializeForSession(int count, List<String> initialIds, BrokerSession session, Integer maxDelayedTasks) {
        if (session == null || !session.belongsTo(source) || !session.isValid()) {
            throw new BrokerFencedException("Current Broker session required");
        }
        initializeInternal(count, initialIds, session, maxDelayedTasks);
    }

    private void initializeInternal(int count, List<String> initialIds, BrokerSession session, Integer maxDelayedTasks) {
        if (count <= 0 || initialIds == null || initialIds.isEmpty()) {
            throw new IllegalArgumentException("Positive bucket count and initial Broker IDs required");
        }
        if (maxDelayedTasks != null) {
            DelayedBacklog.bucketLimit(maxDelayedTasks, count, 0);
        }
        initialIds.forEach(JdbcBucketStore::validateId);
        List<String> ids = initialIds.stream().distinct().sorted().toList();
        String json = dev.asteria.common.json.Json.write(ids);
        transactions.executeWithoutResult(status -> {
            if (session != null) {
                List<String> member = jdbc.query("SELECT id FROM ast_brokers WHERE id=? AND instance_id=? "
                                + "AND status='ONLINE' FOR SHARE", (row, index) -> row.getString(1),
                        session.getBrokerId(), session.getInstanceId());
                if (member.isEmpty() || !session.isValid()) {
                    throw new BrokerFencedException("Broker session no longer current");
                }
            }
            Map<String, Object> config = jdbc.queryForMap("SELECT * FROM ast_cluster_config WHERE id=1 FOR UPDATE");
            if (((Number) config.get("bucket_count")).intValue() != count) {
                throw new IllegalStateException("Bucket count differs from persisted cluster configuration");
            }
            if (session == null && jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets WHERE owner_instance_id IS NOT NULL", Integer.class) > 0) {
                throw new IllegalStateException("Bound Bucket ownership requires the later production fencing integration");
            }
            String persisted = jdbc.queryForObject("SELECT JSON_EXTRACT(initial_brokers,'$') FROM ast_cluster_config WHERE id=1", String.class);
            if (persisted == null) {
                if (jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets", Integer.class) != 0) {
                    throw new IllegalStateException("Uninitialized cluster has an unexpected ownership map");
                }
                long initializedAt = databaseNow();
                long reservationExpiry = Math.addExact(initializedAt, 30000);
                for (int bucket = 0; bucket < count; bucket++) {
                    jdbc.update("""
                            INSERT INTO ast_buckets(id,owner_broker_id,state,epoch,owner_instance_id,
                                lease_expire_at_ms,updated_at_ms) VALUES(?,?,'ACTIVE',1,NULL,?,?)
                            """, bucket, ids.get(bucket % ids.size()), reservationExpiry, initializedAt);
                }
                jdbc.update("UPDATE ast_cluster_config SET initial_brokers=? WHERE id=1", json);
            } else if (!dev.asteria.common.json.Json.read(persisted, com.fasterxml.jackson.databind.JsonNode.class)
                    .equals(dev.asteria.common.json.Json.tree(ids))) {
                throw new IllegalStateException("Initial Broker IDs differ from persisted configuration");
            }
            int actualCount = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets", Integer.class);
            int validCount = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets WHERE id>=0 AND id<? "
                    + "AND state IN ('ACTIVE','DRAINING','RECOVERING') AND owner_broker_id<>''", Integer.class, count);
            if (actualCount != count || validCount != count) {
                throw new IllegalStateException("Persisted Bucket ownership map is incomplete or invalid");
            }
            if (maxDelayedTasks != null) {
                initializeBacklogLimit(count, maxDelayedTasks, (Number) config.get("max_delayed_tasks"));
            }
            if (session != null && !session.isValid()) {
                throw new BrokerFencedException("Broker session no longer current");
            }
        });
    }

    private void initializeBacklogLimit(int count, int maxDelayedTasks, Number persisted) {
        if (persisted != null) {
            if (persisted.intValue() != maxDelayedTasks) {
                throw new IllegalStateException("Delayed backlog limit differs from persisted cluster configuration");
            }
            return;
        }
        List<Integer> overLimit = jdbc.query("""
                SELECT id FROM ast_buckets
                WHERE delayed_task_count > (? DIV ?) + IF(id < MOD(?,?),1,0)
                ORDER BY id
                """, (row, index) -> row.getInt(1), maxDelayedTasks, count, maxDelayedTasks, count);
        if (!overLimit.isEmpty()) {
            throw new IllegalStateException("Existing DELAYED Task counts exceed the configured limit for Buckets " + overLimit);
        }
        jdbc.update("UPDATE ast_cluster_config SET max_delayed_tasks=? WHERE id=1", maxDelayedTasks);
    }

    public int bucketFor(String id) {
        Integer count = jdbc.queryForObject("SELECT bucket_count FROM ast_cluster_config WHERE id=1", Integer.class);
        return BucketAssignment.bucketFor(id, count);
    }

    public BucketData getBucket(int id) {
        List<BucketData> rows = jdbc.query("SELECT * FROM ast_buckets WHERE id=?", this::bucket, id);
        if (rows.isEmpty()) {
            throw new NoSuchElementException("Bucket " + id);
        }
        return rows.get(0);
    }

    public List<BucketData> buckets() {
        return jdbc.query("SELECT * FROM ast_buckets ORDER BY id", this::bucket);
    }

    public void registerBroker(String id, String httpAddress, Instant now) {
        validateId(id);
        if (httpAddress == null || httpAddress.isBlank()) {
            throw new IllegalArgumentException("HTTP address required");
        }
        transactions.executeWithoutResult(status -> {
            List<Map<String, Object>> existing = jdbc.queryForList("SELECT instance_id FROM ast_brokers WHERE id=? FOR UPDATE", id);
            if (!existing.isEmpty() && existing.get(0).get("instance_id") != null) {
                throw new IllegalStateException("Explicit Broker session cannot be overwritten by legacy registration");
            }
            jdbc.update("""
                    INSERT INTO ast_brokers(id,http_address,status,heartbeat_at_ms) VALUES(?,?,'ONLINE',?)
                    ON DUPLICATE KEY UPDATE
                        http_address=IF(instance_id IS NULL,VALUES(http_address),http_address),
                        status=IF(instance_id IS NULL,VALUES(status),status),
                        heartbeat_at_ms=IF(instance_id IS NULL,VALUES(heartbeat_at_ms),heartbeat_at_ms)
                    """, id, httpAddress, now.toEpochMilli());
            // An absent-row lookup cannot exclude a concurrent explicit Session insert.
            if (jdbc.queryForObject("SELECT COUNT(*) FROM ast_brokers WHERE id=? AND instance_id IS NOT NULL",
                    Integer.class, id) > 0) {
                throw new IllegalStateException("Explicit Broker session cannot be overwritten by legacy registration");
            }
        });
    }

    /** Opens an explicit session with failover readiness withheld until startup recovery completes. */
    public BrokerSession openSession(String id, String httpAddress) {
        validateId(id);
        if (httpAddress == null || httpAddress.isBlank()) {
            throw new IllegalArgumentException("HTTP address required");
        }
        BrokerIdentityLock identity = new BrokerIdentityLock(source, id);
        String instanceId = UUID.randomUUID().toString();
        try {
            transactions.executeWithoutResult(status -> {
                jdbc.queryForList("SELECT id FROM ast_brokers WHERE id=? FOR UPDATE", id);
                if (!identity.isValid()) {
                    throw new IllegalStateException("Broker identity lost before session registration");
                }
                jdbc.update("""
                        INSERT INTO ast_brokers(id,http_address,status,heartbeat_at_ms,instance_id,failover_ready,rebalance_ready)
                        VALUES(?,?,'ONLINE',?,?,FALSE,FALSE) ON DUPLICATE KEY UPDATE
                            http_address=VALUES(http_address),status='ONLINE',
                            heartbeat_at_ms=VALUES(heartbeat_at_ms),instance_id=VALUES(instance_id),
                            failover_ready=FALSE,rebalance_ready=FALSE
                        """, id, httpAddress, databaseNow(), instanceId);
            });
            return new BrokerSession(source, id, instanceId, identity);
        } catch (RuntimeException failure) {
            identity.close();
            throw failure;
        }
    }

    public void heartbeat(BrokerSession session) {
        sessionUpdate(session, null);
    }

    /** Advertises eligibility only for a valid current session; withdrawal is safe after identity loss. */
    public void setFailoverReady(BrokerSession session, boolean ready) {
        if (session == null || !session.belongsTo(source)) {
            throw new IllegalArgumentException("Session must belong to this data source");
        }
        if (!ready) {
            jdbc.update("UPDATE ast_brokers SET failover_ready=FALSE WHERE id=? AND instance_id=?",
                    session.getBrokerId(), session.getInstanceId());
            return;
        }
        if (!session.isValid()) {
            throw new BrokerFencedException("Current Broker session required");
        }
        transactions.executeWithoutResult(status -> {
            List<String> current = jdbc.query("SELECT id FROM ast_brokers WHERE id=? AND instance_id=? "
                            + "AND status='ONLINE' FOR UPDATE", (row, index) -> row.getString(1),
                    session.getBrokerId(), session.getInstanceId());
            if (current.isEmpty() || !session.isValid()) {
                throw new BrokerFencedException("Broker session no longer current");
            }
            jdbc.update("UPDATE ast_brokers SET failover_ready=TRUE WHERE id=? AND instance_id=?",
                    session.getBrokerId(), session.getInstanceId());
            if (!session.isValid()) {
                throw new BrokerFencedException("Broker session no longer current");
            }
        });
    }

    public void advertise(BrokerSession session, String address) {
        if (address == null || address.isBlank()) {
            throw new IllegalArgumentException("HTTP address required");
        }
        sessionUpdate(session, address);
    }

    private void sessionUpdate(BrokerSession session, String address) {
        if (session == null || !session.belongsTo(source) || !session.isValid()) {
            throw new BrokerFencedException("Current Broker session required");
        }
        transactions.executeWithoutResult(status -> {
            List<String> members = jdbc.query("SELECT id FROM ast_brokers WHERE id=? AND instance_id=? FOR UPDATE",
                    (row, index) -> row.getString(1), session.getBrokerId(), session.getInstanceId());
            if (members.isEmpty() || !session.isValid()) {
                throw new BrokerFencedException("Broker session no longer current");
            }
            jdbc.update("UPDATE ast_brokers SET status='ONLINE',heartbeat_at_ms="
                    + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED),http_address=COALESCE(?,http_address) "
                    + "WHERE id=? AND instance_id=?", address, session.getBrokerId(), session.getInstanceId());
            if (!session.isValid()) {
                throw new BrokerFencedException("Broker session no longer current");
            }
        });
    }

    public void heartbeat(String id, Instant now) {
        if (jdbc.update("UPDATE ast_brokers SET status='ONLINE',heartbeat_at_ms=? WHERE id=? AND instance_id IS NULL", now.toEpochMilli(), id) == 0) {
            if (jdbc.queryForObject("SELECT COUNT(*) FROM ast_brokers WHERE id=?", Integer.class, id) > 0) {
                throw new IllegalStateException("Legacy heartbeat cannot update an explicit Broker session");
            }
            throw new NoSuchElementException("Broker " + id);
        }
    }

    public void offline(String id, Instant now) {
        jdbc.update("UPDATE ast_brokers SET status='OFFLINE',heartbeat_at_ms=? WHERE id=? AND instance_id IS NULL", now.toEpochMilli(), id);
    }

    public List<BrokerData> brokers(Instant now) {
        return jdbc.query("SELECT * FROM ast_brokers ORDER BY id", (row, index) -> new BrokerData(row.getString("id"),
                row.getString("http_address"), online(row.getString("status"), row.getLong("heartbeat_at_ms"), now) ? "ONLINE" : "OFFLINE",
                Instant.ofEpochMilli(row.getLong("heartbeat_at_ms")), row.getString("instance_id"), row.getBoolean("failover_ready")));
    }

    public BucketTransferData requestTransfer(int bucketId, String target, Instant now) {
        validateId(target);
        BucketData snapshot = getBucket(bucketId);
        return transactions.execute(status -> {
            lockMigrationControl();
            lockMembers(snapshot.getOwnerBrokerId(), target);
            BucketData bucket = lockedBucket(bucketId);
            requireUnbound(bucket);
            if (!java.util.Objects.equals(snapshot.getOwnerBrokerId(), bucket.getOwnerBrokerId())) {
                throw new IllegalStateException("Bucket owner changed during admission");
            }
            if (!bucket.getState().equals("ACTIVE") || target.equals(bucket.getOwnerBrokerId())) {
                throw new IllegalStateException("Bucket already draining or target is current owner");
            }
            if (!alive(target, now)) {
                throw new IllegalStateException("Target Broker is offline");
            }
            admitManual(bucketId, databaseNow());
            String id = UUID.randomUUID().toString();
            jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms) "
                    + "VALUES(?,?,?,?,'DRAINING',?)", id, bucketId, bucket.getOwnerBrokerId(), target, now.toEpochMilli());
            jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id=?,updated_at_ms=? WHERE id=?",
                    id, databaseNow(), bucketId);
            return getTransfer(id);
        });
    }

    /** Starts an explicit handoff under the current source grant. */
    public BucketTransferData requestTransfer(int bucketId, String target, Instant now,
                                              BucketWriteScope scope, BrokerSession session,
                                              BucketAuthorization authorization) {
        validateId(target);
        BucketWriteGuard guard = new BucketWriteGuard(source, session, authorization, telemetry);
        return transactions.execute(status -> {
            lockMigrationControl();
            lockMembers(scope.getBrokerId(), target);
            guard.lock(scope, true);
            if (scope.getBucketId() != bucketId || target.equals(scope.getBrokerId())) {
                throw new IllegalArgumentException("Invalid transfer source or target");
            }
            long time = databaseNow();
            if (eligibleTarget(target, time, false).isEmpty()) {
                throw new IllegalStateException("Target Broker is offline");
            }
            admitManual(bucketId, time);
            String id = UUID.randomUUID().toString();
            jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch) "
                            + "VALUES(?,?,?,?,'DRAINING',?,?)", id, bucketId, scope.getBrokerId(), target, time, scope.getEpoch());
            jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id=?,updated_at_ms=? WHERE id=?", id, time, bucketId);
            guard.beforeCommit(scope, false);
            return getTransfer(id);
        });
    }

    public BucketTransferData cancelTransfer(String id, Instant now, BucketWriteScope scope,
                                             BrokerSession session, BucketAuthorization authorization) {
        BucketWriteGuard guard = new BucketWriteGuard(source, session, authorization, telemetry);
        return transactions.execute(status -> {
            guard.lock(scope, false);
            BucketTransferData transfer = getTransfer(id);
            validateIntentGrant(lockIntent(transfer), scope);
            lockTransfer(id);
            int changed = jdbc.update("UPDATE ast_bucket_transfers SET status='CANCELLED',blocked_reason=NULL,finished_at_ms=? "
                            + "WHERE id=? AND bucket_id=? AND source_broker_id=? AND source_epoch=? AND status='DRAINING'",
                    databaseNow(), id, scope.getBucketId(), scope.getBrokerId(), scope.getEpoch());
            if (changed != 1 || !id.equals(lockedBucket(scope.getBucketId()).getTransferId())) {
                throw new IllegalStateException("Transfer is no longer current");
            }
            jdbc.update("UPDATE ast_buckets SET state='ACTIVE',transfer_id=NULL,updated_at_ms=? WHERE id=?", databaseNow(), scope.getBucketId());
            finishIntent(transfer, "CANCELLED", "MANUAL_CANCELLED", databaseNow());
            guard.beforeCommit(scope, true);
            return getTransfer(transfer.getId());
        });
    }

    /**
     * Starts a bounded number of this Session's reservations, then advances its existing
     * handoffs using the caller's actual local queue/RPC/report/recovery activity predicate.
     */
    public void processRebalance(BrokerSession session, BucketAuthorization authorization, IntPredicate localIdle) {
        Objects.requireNonNull(localIdle, "Local activity predicate required");
        BucketWriteGuard guard = new BucketWriteGuard(source, session, authorization, telemetry);
        List<String> intents = jdbc.queryForList("SELECT id FROM ast_rebalance_intents WHERE source_broker_id=? "
                        + "AND source_instance_id=? AND status='READY' ORDER BY bucket_id LIMIT ?", String.class,
                session.getBrokerId(), session.getInstanceId(), migrationPolicy.getBatchSize());
        RuntimeException firstFailure = null;
        for (String id : intents) {
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
            try {
                beginAutomatic(id, session, authorization, guard);
            } catch (RuntimeException failure) {
                firstFailure = collectFailure(firstFailure, failure);
            }
        }
        try {
            advanceTransfers(session, Instant.now(), localIdle, authorization);
        } catch (RuntimeException failure) {
            firstFailure = collectFailure(firstFailure, failure);
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private void beginAutomatic(String id, BrokerSession session, BucketAuthorization authorization, BucketWriteGuard guard) {
        Map<String, Object> snapshot = jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE id=?", id);
        int bucketId = ((Number) snapshot.get("bucket_id")).intValue();
        BucketWriteScope scope = authorization.currentScope(bucketId).orElse(null);
        if (scope == null) {
            return;
        }
        transactions.executeWithoutResult(transaction -> {
            Map<String, Object> control = lockMigrationControl();
            String membership = JdbcRebalanceStore.lockMembershipSignature(jdbc);
            long time = databaseNow();
            if (((Number) control.get("lease_expire_at_ms")).longValue() <= time
                    || !membership.equals(control.get("layout_key")) || !membership.equals(control.get("membership_signature"))) {
                return;
            }
            guard.lock(scope, true);
            Map<String, Object> intent = jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE id=? FOR UPDATE", id);
            if (!"READY".equals(intent.get("status"))) {
                return;
            }
            BucketData bucket = lockedBucket(bucketId);
            if (intent.get("transfer_id") != null || bucket.getTransferId() != null
                    || !jdbc.queryForList("SELECT id FROM ast_bucket_transfers WHERE bucket_id=? AND status='DRAINING' FOR UPDATE", bucketId).isEmpty()) {
                throw new IllegalStateException("Reservation already has transfer activity");
            }
            if (scope.getBucketId() != bucketId || !scope.getBrokerId().equals(intent.get("source_broker_id"))
                    || !scope.getInstanceId().equals(intent.get("source_instance_id"))
                    || scope.getEpoch() != ((Number) intent.get("source_epoch")).longValue()
                    || !membership.equals(intent.get("layout_key"))) {
                throw new BrokerFencedException("Reservation no longer matches the actual source grant");
            }
            List<String> target = eligibleTarget((String) intent.get("target_broker_id"), time, true);
            if (target.isEmpty() || !target.get(0).equals(intent.get("target_instance_id"))) {
                return;
            }
            int attempts = ((Number) intent.get("attempt_count")).intValue();
            if (attempts >= migrationPolicy.getMaxMigrationAttempts()) {
                jdbc.update("UPDATE ast_rebalance_intents SET status='FAILED',blocked_reason='ATTEMPTS_EXHAUSTED',updated_at_ms=? WHERE id=?", time, id);
                return;
            }
            String transfer = UUID.randomUUID().toString();
            jdbc.update("UPDATE ast_rebalance_intents SET status='DRAINING',attempt_count=?,next_retry_at_ms=0,"
                    + "blocked_reason=NULL,transfer_id=?,updated_at_ms=? WHERE id=?", attempts + 1, transfer, time, id);
            jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch,origin,intent_id) "
                            + "VALUES(?,?,?,?,'DRAINING',?,?,'AUTO',?)", transfer, bucketId, session.getBrokerId(),
                    intent.get("target_broker_id"), time, scope.getEpoch(), id);
            jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id=?,updated_at_ms=? WHERE id=?", transfer, time, bucketId);
            guard.beforeCommit(scope, false);
            long committedAt = databaseNow();
            List<String> finalTarget = eligibleTarget((String) intent.get("target_broker_id"), committedAt, true);
            if (((Number) control.get("lease_expire_at_ms")).longValue() <= committedAt
                    || !alive(scope.getBrokerId(), Instant.ofEpochMilli(committedAt))
                    || finalTarget.isEmpty() || !target.get(0).equals(finalTarget.get(0))) {
                throw new BrokerFencedException("Coordinator term or member health expired before reservation start committed");
            }
        });
    }

    private static RuntimeException collectFailure(RuntimeException first, RuntimeException next) {
        if (first == null) {
            return next;
        }
        first.addSuppressed(next);
        return first;
    }

    /** Completes a drained handoff using source authority, independently of the coordinator lease. */
    public void advanceTransfers(BrokerSession session, Instant now, IntPredicate localIdle,
                                 BucketAuthorization authorization) {
        int cursor = transferCursors.getOrDefault(session.getBrokerId(), -1);
        List<Map<String, Object>> ids = pendingTransfers(session.getBrokerId(), cursor);
        if (ids.isEmpty() && cursor >= 0) {
            ids = pendingTransfers(session.getBrokerId(), -1);
        }
        RuntimeException firstFailure = null;
        for (Map<String, Object> entry : ids) {
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
            String id = (String) entry.get("id");
            transferCursors.put(session.getBrokerId(), ((Number) entry.get("bucket_id")).intValue());
            try {
                transactions.executeWithoutResult(status -> {
                    BucketTransferData transfer = getTransfer(id);
                    BucketWriteScope scope = authorization.currentScope(transfer.getBucketId()).orElse(null);
                    if (scope == null) {
                        return;
                    }
                    List<String> members = new ArrayList<>(List.of(session.getBrokerId(), transfer.getTargetBrokerId()));
                    Collections.sort(members);
                    for (String member : members) {
                        jdbc.queryForList("SELECT id FROM ast_brokers WHERE id=? FOR SHARE", member);
                    }
                    BucketWriteGuard guard = new BucketWriteGuard(source, session, authorization, telemetry);
                    guard.lock(scope, false);
                    BucketData bucket = lockedBucket(scope.getBucketId());
                    transfer = getTransfer(id);
                    if (!"DRAINING".equals(transfer.getStatus()) || !id.equals(bucket.getTransferId())) {
                        return;
                    }
                    Map<String, Object> intent = lockIntent(transfer);
                    lockTransfer(id);
                    Integer valid = jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers WHERE id=? AND source_epoch=?",
                            Integer.class, id, scope.getEpoch());
                    if (valid == null || valid != 1) {
                        throw new BrokerFencedException("Transfer source epoch changed");
                    }
                    long time = databaseNow();
                    // startupAcquire may renew the durable transfer under a newer grant of the same
                    // Broker. That grant can cancel the obsolete plan, never complete its old intent.
                    if (intent != null && scope.getBrokerId().equals(intent.get("source_broker_id"))
                            && scope.getEpoch() > ((Number) intent.get("source_epoch")).longValue()) {
                        cancelAutomatic(transfer, intent, scope, "CANCELLED", "OBSOLETE_SOURCE_GRANT", time);
                        guard.beforeCommit(scope, true);
                        return;
                    }
                    validateIntentGrant(intent, scope);
                    String blocked = blocked(transfer, Instant.ofEpochMilli(time), localIdle);
                    List<String> target = eligibleTarget(transfer.getTargetBrokerId(), time, intent != null);
                    if (target.isEmpty()) {
                        blocked = "TARGET_OFFLINE";
                    } else if (intent != null && !target.get(0).equals(intent.get("target_instance_id"))) {
                        blocked = "TARGET_SESSION_CHANGED";
                    }
                    if (intent != null && "OBSOLETE_PLAN".equals(intent.get("blocked_reason"))) {
                        cancelAutomatic(transfer, intent, scope, "CANCELLED", "OBSOLETE_PLAN", time);
                        guard.beforeCommit(scope, true);
                        return;
                    }
                    if (intent != null && time >= Math.addExact(transfer.getCreatedAt().toEpochMilli(), migrationPolicy.getDrainTimeoutMillis())) {
                        boolean exhausted = ((Number) intent.get("attempt_count")).intValue() >= migrationPolicy.getMaxMigrationAttempts();
                        cancelAutomatic(transfer, intent, scope, exhausted ? "FAILED" : "RETRY_WAIT", "DRAIN_TIMEOUT", time);
                        guard.beforeCommit(scope, true);
                        return;
                    }
                    if (blocked != null) {
                        jdbc.update("UPDATE ast_bucket_transfers SET blocked_reason=? WHERE id=?", blocked, id);
                        if (intent != null) {
                            jdbc.update("UPDATE ast_rebalance_intents SET blocked_reason=?,updated_at_ms=? WHERE id=?", blocked, time, transfer.getIntentId());
                        }
                        guard.beforeCommit(scope, false);
                        return;
                    }
                    guard.beforeCommit(scope, false);
                    long expiry = Math.addExact(time, bucketLeaseMillis);
                    long epoch = Math.addExact(scope.getEpoch(), 1);
                    jdbc.update("UPDATE ast_buckets SET owner_broker_id=?,owner_instance_id=?,epoch=?,state='ACTIVE',"
                                    + "transfer_id=NULL,lease_expire_at_ms=?,updated_at_ms=? WHERE id=?",
                            transfer.getTargetBrokerId(), target.get(0), epoch, expiry, time, bucket.getId());
                    jdbc.update("UPDATE ast_bucket_transfers SET status='COMPLETED',blocked_reason=NULL,finished_at_ms=? WHERE id=?", time, id);
                    finishIntent(transfer, "COMPLETED", null, time);
                    if (telemetry != Telemetry.OFF) {
                        BucketTransferData completed = transfer;
                        CommittedObservation.register(() -> {
                            telemetry.increment(Telemetry.Count.BUCKET_REBALANCE_COUNT);
                            telemetry.event("bucket_rebalanced", "bucketId", bucket.getId(), "bucketEpoch", epoch,
                                    "origin", completed.getOrigin(), "target", completed.getTargetBrokerId());
                        });
                    }
                    long committedAt = databaseNow();
                    List<String> finalTarget = eligibleTarget(transfer.getTargetBrokerId(), committedAt, intent != null);
                    if (!session.isValid() || !authorization.isCurrent(scope) || databaseNow() >= bucket.getLeaseExpireAt().toEpochMilli()
                            || committedAt >= expiry || !alive(session.getBrokerId(), Instant.ofEpochMilli(committedAt))
                            || finalTarget.isEmpty() || !target.get(0).equals(finalTarget.get(0))) {
                        throw new BrokerFencedException("Transfer grant or member health expired before commit");
                    }
                });
            } catch (RuntimeException failure) {
                if (firstFailure == null) {
                    firstFailure = failure;
                } else {
                    firstFailure.addSuppressed(failure);
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private List<Map<String, Object>> pendingTransfers(String brokerId, int afterBucket) {
        return jdbc.queryForList("SELECT id,bucket_id FROM ast_bucket_transfers WHERE source_broker_id=? "
                        + "AND status='DRAINING' AND bucket_id>? ORDER BY bucket_id LIMIT ?",
                brokerId, afterBucket, migrationPolicy.getMaxConcurrentMigrations());
    }

    public BucketTransferData getTransfer(String id) {
        List<BucketTransferData> rows = jdbc.query("SELECT * FROM ast_bucket_transfers WHERE id=?", this::transfer, id);
        if (rows.isEmpty()) {
            throw new NoSuchElementException("Transfer " + id);
        }
        return rows.get(0);
    }

    public BucketTransferData cancelTransfer(String id, Instant now) {
        return transactions.execute(status -> {
            BucketTransferData current = getTransfer(id);
            BucketData bucket = lockedBucket(current.getBucketId());
            requireUnbound(bucket);
            current = getTransfer(id);
            if (!current.getStatus().equals("DRAINING") || !id.equals(bucket.getTransferId())) {
                throw new IllegalStateException("Transfer has finished");
            }
            jdbc.update("UPDATE ast_buckets SET state='ACTIVE',transfer_id=NULL,updated_at_ms=? WHERE id=?",
                    databaseNow(), bucket.getId());
            jdbc.update("UPDATE ast_bucket_transfers SET status='CANCELLED',blocked_reason=NULL,finished_at_ms=? WHERE id=?", now.toEpochMilli(), id);
            return getTransfer(id);
        });
    }

    /** Only the recorded source may commit, after local and database work has drained. */
    public void advanceTransfers(String brokerId, Instant now, IntPredicate localIdle) {
        List<String> ids = jdbc.queryForList("SELECT id FROM ast_bucket_transfers WHERE source_broker_id=? AND status='DRAINING'", String.class, brokerId);
        for (String id : ids) {
            transactions.executeWithoutResult(status -> {
                BucketTransferData current = getTransfer(id);
                BucketData bucket = lockedBucket(current.getBucketId());
                requireUnbound(bucket);
                current = getTransfer(id);
                if (!current.getStatus().equals("DRAINING") || !id.equals(bucket.getTransferId())) {
                    return;
                }
                String blocked = blocked(current, now, localIdle);
                if (blocked == null) {
                    blocked = blocked(current, now, localIdle);
                }
                if (blocked != null) {
                    jdbc.update("UPDATE ast_bucket_transfers SET blocked_reason=? WHERE id=?", blocked, id);
                    return;
                }
                long changedAt = databaseNow();
                long epoch = Math.addExact(bucket.getEpoch(), 1);
                int changed = jdbc.update("""
                        UPDATE ast_buckets SET owner_broker_id=?,state='ACTIVE',transfer_id=NULL,
                            epoch=?,lease_expire_at_ms=?,updated_at_ms=?
                        WHERE id=? AND owner_broker_id=? AND epoch=? AND owner_instance_id IS NULL
                            AND state='DRAINING' AND transfer_id=?
                        """, current.getTargetBrokerId(), epoch, Math.addExact(changedAt, 30000), changedAt,
                        bucket.getId(), bucket.getOwnerBrokerId(), bucket.getEpoch(), current.getId());
                if (changed != 1) {
                    throw new IllegalStateException("Legacy Bucket transfer ownership changed");
                }
                jdbc.update("UPDATE ast_bucket_transfers SET status='COMPLETED',blocked_reason=NULL,finished_at_ms=? WHERE id=?", now.toEpochMilli(), id);
            });
        }
    }

    /** Observes blocked handoffs from any healthy Broker without granting ownership changes. */
    public void refreshTransferBlocks(String observingBrokerId, Instant now) {
        if (!alive(observingBrokerId, now)) {
            throw new IllegalStateException("Observing Broker is offline");
        }
        List<String> ids = jdbc.queryForList("SELECT id FROM ast_bucket_transfers WHERE status='DRAINING'", String.class);
        for (String id : ids) {
            transactions.executeWithoutResult(status -> {
                BucketTransferData current = getTransfer(id);
                BucketData bucket = lockedBucket(current.getBucketId());
                current = getTransfer(id);
                if (!current.getStatus().equals("DRAINING") || !id.equals(bucket.getTransferId())) {
                    return;
                }
                String reason = blocked(current, now, ignored -> true);
                if (reason == null && "LOCAL_ACTIVITY".equals(current.getBlockedReason())) {
                    reason = "LOCAL_ACTIVITY";
                }
                jdbc.update("UPDATE ast_bucket_transfers SET blocked_reason=? WHERE id=?", reason, id);
            });
        }
    }

    private String blocked(BucketTransferData transfer, Instant now, IntPredicate idle) {
        if (!alive(transfer.getSourceBrokerId(), now)) {
            return "SOURCE_OFFLINE";
        }
        if (!alive(transfer.getTargetBrokerId(), now)) {
            return "TARGET_OFFLINE";
        }
        if (!idle.test(transfer.getBucketId())) {
            return "LOCAL_ACTIVITY";
        }
        Integer unknown = jdbc.queryForObject("SELECT (SELECT COUNT(*) FROM ast_runs WHERE bucket_id=? AND status='UNKNOWN') "
                + "+ (SELECT COUNT(*) FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=? AND j.status='UNKNOWN') "
                + "+ (SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=? AND t.status='UNKNOWN') "
                + "+ (SELECT COUNT(*) FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id JOIN ast_jobs j ON j.id=t.job_id "
                + "JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=? AND a.status='UNKNOWN')",
                Integer.class, transfer.getBucketId(), transfer.getBucketId(), transfer.getBucketId(), transfer.getBucketId());
        if (unknown != null && unknown > 0) {
            return "UNKNOWN";
        }
        Integer count = jdbc.queryForObject("SELECT (SELECT COUNT(*) FROM ast_runs WHERE bucket_id=? AND status NOT IN ('SUCCESS','FAILED')) "
                + "+ (SELECT COUNT(*) FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=? AND j.status NOT IN ('SUCCESS','FAILED','BLOCKED')) "
                + "+ (SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=? AND t.status NOT IN ('SUCCESS','FAILED','DEAD')) "
                + "+ (SELECT COUNT(*) FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id JOIN ast_jobs j ON j.id=t.job_id "
                + "JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=? AND a.status NOT IN ('SUCCESS','FAILED','TIMED_OUT','LOST'))",
                Integer.class, transfer.getBucketId(), transfer.getBucketId(), transfer.getBucketId(), transfer.getBucketId());
        return count != null && count > 0 ? "DATABASE_ACTIVITY" : null;
    }

    private BucketData lockedBucket(int id) {
        List<BucketData> rows = jdbc.query("SELECT * FROM ast_buckets WHERE id=? FOR UPDATE", this::bucket, id);
        if (rows.isEmpty()) {
            throw new NoSuchElementException("Bucket " + id);
        }
        return rows.get(0);
    }

    private Map<String, Object> lockMigrationControl() {
        migrationPolicy.validateBucketCount(jdbc.queryForObject("SELECT bucket_count FROM ast_cluster_config WHERE id=1", Integer.class));
        return jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1 FOR UPDATE");
    }

    private Map<String, Object> lockIntent(BucketTransferData transfer) {
        if (!"AUTO".equals(transfer.getOrigin())) {
            return null;
        }
        List<Map<String, Object>> intents = jdbc.queryForList("SELECT * FROM ast_rebalance_intents WHERE id=? FOR UPDATE", transfer.getIntentId());
        if (intents.size() != 1) {
            throw new IllegalStateException("Automatic transfer has no intent");
        }
        Map<String, Object> intent = intents.get(0);
        if (!"DRAINING".equals(intent.get("status")) || !transfer.getId().equals(intent.get("transfer_id"))
                || ((Number) intent.get("bucket_id")).intValue() != transfer.getBucketId()
                || !transfer.getSourceBrokerId().equals(intent.get("source_broker_id"))
                || !transfer.getTargetBrokerId().equals(intent.get("target_broker_id"))) {
            throw new IllegalStateException("Automatic transfer intent is inconsistent");
        }
        return intent;
    }

    private void lockTransfer(String id) {
        jdbc.queryForList("SELECT id FROM ast_bucket_transfers WHERE id=? FOR UPDATE", id);
    }

    private void validateIntentGrant(Map<String, Object> intent, BucketWriteScope scope) {
        if (intent != null && (!scope.getBrokerId().equals(intent.get("source_broker_id"))
                || !scope.getInstanceId().equals(intent.get("source_instance_id"))
                || scope.getEpoch() != ((Number) intent.get("source_epoch")).longValue())) {
            throw new BrokerFencedException("Automatic intent belongs to a different source grant");
        }
    }

    private void finishIntent(BucketTransferData transfer, String state, String reason, long time) {
        if ("AUTO".equals(transfer.getOrigin())) {
            int changed = jdbc.update("UPDATE ast_rebalance_intents SET status=?,blocked_reason=?,updated_at_ms=? "
                    + "WHERE id=? AND status='DRAINING' AND transfer_id=?", state, reason, time, transfer.getIntentId(), transfer.getId());
            if (changed != 1) {
                throw new IllegalStateException("Automatic intent changed before transfer completion");
            }
        }
    }

    private void cancelAutomatic(BucketTransferData transfer, Map<String, Object> intent, BucketWriteScope scope,
                                 String state, String reason, long time) {
        long due = "RETRY_WAIT".equals(state) ? migrationPolicy.nextRetryAt(time) : 0;
        jdbc.update("UPDATE ast_buckets SET state='ACTIVE',transfer_id=NULL,updated_at_ms=? WHERE id=?", time, scope.getBucketId());
        jdbc.update("UPDATE ast_bucket_transfers SET status='CANCELLED',blocked_reason=?,finished_at_ms=? WHERE id=?", reason, time, transfer.getId());
        jdbc.update("UPDATE ast_rebalance_intents SET status=?,blocked_reason=?,next_retry_at_ms=?,transfer_id=?,updated_at_ms=? WHERE id=?",
                state, reason, due, "RETRY_WAIT".equals(state) ? null : transfer.getId(), time, intent.get("id"));
    }

    private void lockMembers(String first, String second) {
        for (String member : java.util.stream.Stream.of(first, second).distinct().sorted().toList()) {
            jdbc.queryForList("SELECT id FROM ast_brokers WHERE id=? FOR SHARE", member);
        }
    }

    private List<String> eligibleTarget(String target, long time, boolean readyRequired) {
        return jdbc.query("SELECT instance_id FROM ast_brokers WHERE id=? AND status='ONLINE' "
                        + "AND instance_id IS NOT NULL AND drain_requested=FALSE AND heartbeat_at_ms>=? "
                        + (readyRequired ? "AND rebalance_ready=TRUE" : ""),
                (row, index) -> row.getString(1), target, time - 10000);
    }

    private void admitManual(int bucketId, long time) {
        jdbc.update("UPDATE ast_rebalance_intents SET status='CANCELLED',blocked_reason='MANUAL_PRIORITY',updated_at_ms=? "
                + "WHERE bucket_id=? AND status IN ('QUEUED','READY','RETRY_WAIT')", time, bucketId);
        int draining = jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'", Integer.class);
        if (draining >= migrationPolicy.getMaxConcurrentMigrations()) {
            throw new IllegalStateException("All migration slots are draining");
        }
        int slots = draining + jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'", Integer.class);
        if (slots >= migrationPolicy.getMaxConcurrentMigrations()) {
            List<String> ready = jdbc.queryForList("SELECT id FROM ast_rebalance_intents WHERE status='READY' "
                            + "ORDER BY bucket_id DESC LIMIT ? FOR UPDATE", String.class,
                    slots - migrationPolicy.getMaxConcurrentMigrations() + 1);
            if (ready.size() != slots - migrationPolicy.getMaxConcurrentMigrations() + 1) {
                throw new IllegalStateException("All migration slots are draining");
            }
            for (String intent : ready) {
                jdbc.update("UPDATE ast_rebalance_intents SET status='QUEUED',blocked_reason='MANUAL_PREEMPTED',updated_at_ms=? WHERE id=?", time, intent);
            }
        }
    }

    private boolean alive(String id, Instant now) {
        List<Boolean> rows = jdbc.query("SELECT status,heartbeat_at_ms FROM ast_brokers WHERE id=?", (row, index) ->
                online(row.getString(1), row.getLong(2), now), id);
        return !rows.isEmpty() && rows.get(0);
    }

    private boolean online(String state, long heartbeat, Instant now) {
        return state.equals("ONLINE") && heartbeat >= now.minusSeconds(10).toEpochMilli();
    }

    private BucketData bucket(ResultSet row, int index) throws SQLException {
        return new BucketData(row.getInt("id"), row.getString("owner_broker_id"), row.getString("state"),
                row.getString("transfer_id"), row.getLong("epoch"), row.getString("owner_instance_id"),
                Instant.ofEpochMilli(row.getLong("lease_expire_at_ms")), Instant.ofEpochMilli(row.getLong("updated_at_ms")));
    }

    private void requireUnbound(BucketData bucket) {
        if (bucket.getOwnerInstanceId() != null) {
            throw new IllegalStateException("Legacy handoff cannot modify a bound Bucket session");
        }
    }

    private long databaseNow() {
        return jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
    }

    private BucketTransferData transfer(ResultSet row, int index) throws SQLException {
        Long finished = (Long) row.getObject("finished_at_ms");
        return new BucketTransferData(row.getString("id"), row.getInt("bucket_id"), row.getString("source_broker_id"),
                row.getString("target_broker_id"), row.getString("status"), row.getString("blocked_reason"),
                Instant.ofEpochMilli(row.getLong("created_at_ms")), finished == null ? null : Instant.ofEpochMilli(finished),
                row.getString("origin"), row.getString("intent_id"));
    }
}

