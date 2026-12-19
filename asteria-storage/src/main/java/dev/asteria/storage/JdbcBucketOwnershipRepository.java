package dev.asteria.storage;

import dev.asteria.common.metrics.Telemetry;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Transactional, database-time Bucket ownership operations. */
public final class JdbcBucketOwnershipRepository implements BucketOwnershipRepository {
    private static final String NOW = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED)";
    private final DataSource source;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final long durationMillis;
    private Telemetry telemetry = Telemetry.OFF;

    public JdbcBucketOwnershipRepository(DataSource source, Duration duration, Duration renewalInterval,
                                         Telemetry telemetry) {
        this(source, duration, renewalInterval);
        this.telemetry = telemetry;
    }

    /** Uses a 30-second lease. */
    public JdbcBucketOwnershipRepository(DataSource source) {
        this(source, Duration.ofSeconds(30));
    }

    /** Uses a positive lease duration representable in milliseconds. */
    public JdbcBucketOwnershipRepository(DataSource source, Duration duration) {
        this(source, duration, 5, 10);
    }

    /** Bounds JDBC and transaction timeouts by the Broker renewal interval. */
    public JdbcBucketOwnershipRepository(DataSource source, Duration duration, Duration renewalInterval) {
        this(source, duration, timeoutSeconds(renewalInterval), timeoutSeconds(renewalInterval));
    }

    private JdbcBucketOwnershipRepository(DataSource source, Duration duration, int queryTimeout, int transactionTimeout) {
        this.source = Objects.requireNonNull(source, "source");
        Objects.requireNonNull(duration, "duration");
        try {
            durationMillis = duration.toMillis();
        } catch (ArithmeticException ex) {
            throw new IllegalArgumentException("Lease duration overflows milliseconds", ex);
        }
        if (durationMillis <= 0) {
            throw new IllegalArgumentException("Lease duration must be at least one millisecond");
        }
        jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(queryTimeout);
        transactions = new TransactionTemplate(new DataSourceTransactionManager(source));
        transactions.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        transactions.setTimeout(transactionTimeout);
    }

    private static int timeoutSeconds(Duration renewalInterval) {
        Objects.requireNonNull(renewalInterval, "renewalInterval");
        long seconds = renewalInterval.getSeconds();
        if (seconds < 1) {
            throw new IllegalArgumentException("Renewal interval must be at least one second");
        }
        return (int) Math.min(seconds, 5);
    }

    @Override
    public List<BrokerData> healthyFailoverMembers() {
        return jdbc.query("SELECT * FROM ast_brokers WHERE status='ONLINE' AND failover_ready=TRUE AND drain_requested=FALSE "
                        + "AND instance_id IS NOT NULL AND heartbeat_at_ms>=" + NOW + "-10000 ORDER BY id",
                (row, index) -> new BrokerData(row.getString("id"), row.getString("http_address"),
                        row.getString("status"), Instant.ofEpochMilli(row.getLong("heartbeat_at_ms")),
                        row.getString("instance_id"), row.getBoolean("failover_ready")));
    }

    @Override
    public ExpiredBucketBatch expiredBuckets(int afterBucketId, int limit) {
        if (afterBucketId < -1 || limit < 1) {
            throw new IllegalArgumentException("Cursor must be at least -1 and limit must be positive");
        }
        long now = databaseNow();
        List<BucketData> rows = jdbc.query("SELECT * FROM ast_buckets WHERE id>? "
                        + "AND state IN ('ACTIVE','DRAINING','RECOVERING') AND lease_expire_at_ms<=? ORDER BY id LIMIT ?",
                this::mapBucket, afterBucketId, now, limit);
        return new ExpiredBucketBatch(rows, Instant.ofEpochMilli(now));
    }

    @Override
    public BucketOwnershipResult tryFailover(BucketData expected, BrokerSession candidate) {
        Objects.requireNonNull(expected, "expected");
        return change(expected.getId(), candidate, true, (current, now) -> {
            if (!matches(expected, current) || current.getLeaseExpireAt().toEpochMilli() > now
                    || candidate.getBrokerId().equals(current.getOwnerBrokerId())
                    || !List.of("ACTIVE", "DRAINING", "RECOVERING").contains(current.getState())) {
                return rejected(current, "FAILOVER_PRECONDITION_FAILED");
            }
            List<Map<String, Object>> intents = jdbc.queryForList("SELECT * FROM ast_rebalance_intents WHERE bucket_id=? "
                    + "AND active_bucket_id IS NOT NULL FOR UPDATE", current.getId());
            for (Map<String, Object> intent : intents) {
                boolean currentSourceGrant = Objects.equals(current.getOwnerInstanceId(), intent.get("source_instance_id"))
                        && current.getEpoch() == ((Number) intent.get("source_epoch")).longValue();
                // A same-Broker restart may have advanced this exact durable transfer's grant
                // before crashing again. Its obsolete intent is aborted, never completed.
                boolean supersededTransferGrant = "DRAINING".equals(current.getState())
                        && "DRAINING".equals(intent.get("status"))
                        && Objects.equals(current.getTransferId(), intent.get("transfer_id"))
                        && current.getEpoch() > ((Number) intent.get("source_epoch")).longValue();
                if (!current.getOwnerBrokerId().equals(intent.get("source_broker_id"))
                        || (!currentSourceGrant && !supersededTransferGrant)) {
                    return rejected(current, "FAILOVER_INTENT_MISMATCH");
                }
            }
            if ("DRAINING".equals(current.getState())) {
                if (current.getTransferId() == null) {
                    return rejected(current, "FAILOVER_TRANSFER_MISMATCH");
                }
                List<Map<String, Object>> transfers = jdbc.queryForList("SELECT * FROM ast_bucket_transfers WHERE id=? AND bucket_id=? "
                                + "AND source_broker_id=? AND source_epoch=? AND status='DRAINING' FOR UPDATE",
                        current.getTransferId(), current.getId(),
                        current.getOwnerBrokerId(), current.getEpoch());
                if (transfers.isEmpty() || pendingTransfers(current.getId()) != 1) {
                    return rejected(current, "FAILOVER_TRANSFER_MISMATCH");
                }
                Map<String, Object> transfer = transfers.get(0);
                if ("AUTO".equals(transfer.get("origin"))) {
                    if (intents.size() != 1 || !Objects.equals(transfer.get("intent_id"), intents.get(0).get("id"))
                            || !"DRAINING".equals(intents.get(0).get("status"))
                            || !current.getTransferId().equals(intents.get(0).get("transfer_id"))
                            || !Objects.equals(transfer.get("target_broker_id"), intents.get(0).get("target_broker_id"))) {
                        return rejected(current, "FAILOVER_INTENT_MISMATCH");
                    }
                } else if (transfer.get("intent_id") != null || !intents.isEmpty()) {
                    return rejected(current, "FAILOVER_INTENT_MISMATCH");
                }
            } else if (current.getTransferId() != null || hasPendingTransfer(current.getId())) {
                return rejected(current, "FAILOVER_TRANSFER_MISMATCH");
            }
            long expiry;
            long epoch;
            try {
                expiry = Math.addExact(now, durationMillis);
                epoch = Math.addExact(current.getEpoch(), 1);
            } catch (ArithmeticException overflow) {
                return rejected(current, "OWNERSHIP_OVERFLOW");
            }
            int changed = jdbc.update("UPDATE ast_buckets SET owner_broker_id=?,owner_instance_id=?,epoch=?,"
                            + "state='RECOVERING',transfer_id=NULL,lease_expire_at_ms=?,updated_at_ms=" + NOW
                            + " WHERE id=? AND owner_broker_id=? AND owner_instance_id <=> ? AND epoch=? "
                            + "AND state=? AND transfer_id <=> ? AND lease_expire_at_ms=? AND lease_expire_at_ms<=" + NOW,
                    candidate.getBrokerId(), candidate.getInstanceId(), epoch, expiry, current.getId(),
                    current.getOwnerBrokerId(), current.getOwnerInstanceId(), current.getEpoch(), current.getState(),
                    current.getTransferId(), current.getLeaseExpireAt().toEpochMilli());
            if (changed != 1) {
                return rejected(bucket(current.getId(), false), "FAILOVER_PRECONDITION_FAILED");
            }
            if (current.getTransferId() != null) {
                int finished = jdbc.update("UPDATE ast_bucket_transfers SET status='ABORTED_FAILOVER',"
                                + "blocked_reason='SOURCE_LEASE_EXPIRED',finished_at_ms=" + NOW + " WHERE id=? AND bucket_id=? "
                                + "AND source_broker_id=? AND source_epoch=? AND status='DRAINING'",
                        current.getTransferId(), current.getId(), current.getOwnerBrokerId(), current.getEpoch());
                if (finished != 1) {
                    throw new IllegalStateException("Failover transfer changed while locked");
                }
            }
            for (Map<String, Object> intent : intents) {
                jdbc.update("UPDATE ast_rebalance_intents SET status='ABORTED_FAILOVER',blocked_reason='SOURCE_LEASE_EXPIRED',"
                        + "updated_at_ms=" + NOW + " WHERE id=?", intent.get("id"));
            }
            if (telemetry != Telemetry.OFF) {
                CommittedObservation.register(() -> {
                    telemetry.increment(Telemetry.Count.BUCKET_FAILOVER_COUNT);
                    telemetry.event("bucket_lease_expired", "bucketId", current.getId(),
                            "bucketEpoch", current.getEpoch(), "oldOwner", current.getOwnerBrokerId(),
                            "expiredAt", current.getLeaseExpireAt().toString());
                    telemetry.event("bucket_takeover_committed", "bucketId", current.getId(), "bucketEpoch", epoch);
                });
            }
            return confirmGrant(current.getId());
        });
    }

    @Override
    public BucketOwnershipResult confirmFailover(BucketData expected, BrokerSession candidate) {
        Objects.requireNonNull(expected, "expected");
        return change(expected.getId(), candidate, true, (current, now) -> {
            if (expected.getEpoch() == Long.MAX_VALUE || candidate.getBrokerId().equals(expected.getOwnerBrokerId())
                    || !owned(current, candidate, expected.getEpoch() + 1, now)
                    || !"RECOVERING".equals(current.getState()) || current.getTransferId() != null) {
                return rejected(current, "FAILOVER_NOT_CONFIRMED");
            }
            return confirmGrant(current.getId());
        });
    }

    @Override
    public List<BucketData> assignedTo(String brokerId) {
        JdbcBucketStore.validateId(brokerId);
        return jdbc.query("SELECT * FROM ast_buckets WHERE owner_broker_id=? ORDER BY id", this::mapBucket, brokerId);
    }

    @Override
    public BucketOwnershipResult startupAcquire(BucketData expected, BrokerSession session) {
        Objects.requireNonNull(expected, "expected");
        return change(expected.getId(), session, (current, now) -> {
            if (!matches(expected, current) || !current.getOwnerBrokerId().equals(session.getBrokerId())
                    || (current.getOwnerInstanceId() != null && current.getLeaseExpireAt().toEpochMilli() > now)
                    || !List.of("ACTIVE", "RECOVERING", "DRAINING").contains(current.getState())) {
                return rejected(current, "STARTUP_PRECONDITION_FAILED");
            }
            if (current.getOwnerInstanceId() == null && current.getLeaseExpireAt().toEpochMilli() > now
                    && (!"ACTIVE".equals(current.getState()) || current.getTransferId() != null)) {
                return rejected(current, "STARTUP_PRECONDITION_FAILED");
            }
            long epoch;
            long expiry;
            try {
                epoch = Math.addExact(current.getEpoch(), 1);
                expiry = Math.addExact(now, durationMillis);
            } catch (ArithmeticException overflow) {
                return rejected(current, "OWNERSHIP_OVERFLOW");
            }
            String state = "DRAINING".equals(current.getState()) ? "DRAINING" : "RECOVERING";
            int changed = update(current, session.getBrokerId(), session.getInstanceId(), epoch, state, expiry,
                    current.getLeaseExpireAt().toEpochMilli() > now);
            if (changed != 1) {
                return rejected(bucket(current.getId(), false), "STARTUP_PRECONDITION_FAILED");
            }
            if (current.getTransferId() != null) {
                int transfers = jdbc.update("UPDATE ast_bucket_transfers SET source_epoch=? WHERE id=? "
                                + "AND bucket_id=? AND source_broker_id=? AND status='DRAINING'",
                        epoch, current.getTransferId(), current.getId(), session.getBrokerId());
                if (transfers != 1) {
                    throw new IllegalStateException("Draining Bucket has no matching transfer");
                }
            }
            return confirmGrant(current.getId());
        });
    }

    @Override
    public BucketOwnershipResult activate(BucketWriteScope scope, BrokerSession session) {
        Objects.requireNonNull(scope, "scope");
        return change(scope.getBucketId(), session, (current, now) -> {
            if (!scope.getBrokerId().equals(session.getBrokerId())
                    || !scope.getInstanceId().equals(session.getInstanceId())
                    || !owned(current, session, scope.getEpoch(), now) || !"RECOVERING".equals(current.getState())) {
                return rejected(current, "ACTIVATION_PRECONDITION_FAILED");
            }
            int changed = update(current, current.getOwnerBrokerId(), current.getOwnerInstanceId(), current.getEpoch(),
                    "ACTIVE", current.getLeaseExpireAt().toEpochMilli(), true);
            if (changed == 1 && telemetry.logging()) {
                CommittedObservation.register(() -> telemetry.event("bucket_activated",
                        "bucketId", scope.getBucketId(), "bucketEpoch", scope.getEpoch()));
            }
            return changed == 1 ? confirmGrant(current.getId()) : rejected(bucket(current.getId(), false), "ACTIVATION_PRECONDITION_FAILED");
        });
    }

    @Override
    public BucketData getOwnership(int id) {
        validateId(id);
        return bucket(id, false);
    }

    @Override
    public BucketOwnershipResult bindInitialOwnership(BucketData expected, BrokerSession session) {
        Objects.requireNonNull(expected, "expected");
        return change(expected.getId(), session, (current, now) -> {
            if (!matches(expected, current) || current.getOwnerInstanceId() != null
                    || !current.getOwnerBrokerId().equals(session.getBrokerId())
                    || !"ACTIVE".equals(current.getState()) || current.getTransferId() != null
                    || current.getLeaseExpireAt().toEpochMilli() <= now || hasPendingTransfer(current.getId())) {
                return rejected(current, "INITIAL_RESERVATION_MISMATCH");
            }
            return grant(current, session, now, true);
        });
    }

    @Override
    public BucketOwnershipResult tryClaimExpired(BucketData expected, BrokerSession session) {
        Objects.requireNonNull(expected, "expected");
        return change(expected.getId(), session, (current, now) -> {
            if (!matches(expected, current) || current.getLeaseExpireAt().toEpochMilli() > now
                    || !("ACTIVE".equals(current.getState()) || "RECOVERING".equals(current.getState()))
                    || current.getTransferId() != null || hasPendingTransfer(current.getId())) {
                return rejected(current, "CLAIM_PRECONDITION_FAILED");
            }
            return grant(current, session, now, false);
        });
    }

    @Override
    public BucketOwnershipResult renew(int id, BrokerSession session, long expectedEpoch) {
        BucketOwnershipResult result;
        try {
            result = renewGrant(id, session, expectedEpoch);
        } catch (RuntimeException failure) {
            renewalFailed(id, expectedEpoch);
            throw failure;
        }
        if (!result.isApplied()) {
            renewalFailed(id, expectedEpoch);
        }
        return result;
    }

    @Override
    public Map<Integer, BucketOwnershipResult> renewActive(List<BucketWriteScope> scopes, BrokerSession session) {
        if (scopes.isEmpty() || scopes.size() > 8 || !session.belongsTo(source)) {
            throw new IllegalArgumentException("Expected 1..8 local Bucket scopes");
        }
        Map<Integer, Long> epochs = new java.util.TreeMap<>();
        for (BucketWriteScope scope : scopes) {
            validateId(scope.getBucketId());
            validateEpoch(scope.getEpoch());
            if (!session.getBrokerId().equals(scope.getBrokerId())
                    || !session.getInstanceId().equals(scope.getInstanceId())
                    || epochs.put(scope.getBucketId(), scope.getEpoch()) != null) {
                throw new IllegalArgumentException("Foreign or duplicate grant");
            }
        }
        if (!session.isValid()) {
            return Map.of();
        }
        return transactions.execute(status -> {
            var members = jdbc.query("SELECT 1 FROM ast_brokers WHERE id=? AND instance_id=? AND status='ONLINE' FOR SHARE",
                    (row, index) -> row.getInt(1), session.getBrokerId(), session.getInstanceId());
            if (members.isEmpty()) {
                return Map.of();
            }
            // Never queue behind a hot Bucket while holding an unrelated lease row.
            String sql = "SELECT * FROM ast_buckets WHERE id IN ("
                    + String.join(",", java.util.Collections.nCopies(epochs.size(), "?")) + ") ORDER BY id";
            List<BucketData> rows = jdbc.query(sql + " FOR UPDATE SKIP LOCKED", this::mapBucket, epochs.keySet().toArray());
            if (!session.isValid()) {
                return Map.of();
            }
            long now = databaseNow();
            Map<Integer, Long> renewed = new java.util.HashMap<>();
            for (BucketData row : rows) {
                if ("ACTIVE".equals(row.getState()) && owned(row, session, epochs.get(row.getId()), now)) {
                    long expiry = Math.max(row.getLeaseExpireAt().toEpochMilli(), Math.addExact(now, durationMillis));
                    if (update(row, session.getBrokerId(), session.getInstanceId(), row.getEpoch(), "ACTIVE", expiry, true) == 1) {
                        renewed.put(row.getId(), expiry);
                    }
                }
            }
            if (renewed.isEmpty()) {
                return Map.of();
            }
            List<BucketData> confirmed = jdbc.query(sql, this::mapBucket, epochs.keySet().toArray());
            long end = databaseNow();
            Map<Integer, BucketOwnershipResult> results = new java.util.HashMap<>();
            for (BucketData row : confirmed) {
                if (Objects.equals(renewed.get(row.getId()), row.getLeaseExpireAt().toEpochMilli())
                        && "ACTIVE".equals(row.getState()) && owned(row, session, epochs.get(row.getId()), end)) {
                    results.put(row.getId(), new BucketOwnershipResult(true, row, null, Instant.ofEpochMilli(end)));
                }
            }
            if (results.size() != renewed.size() || !session.isValid()) {
                status.setRollbackOnly();
                return Map.of();
            }
            if (telemetry.enabled()) {
                renewed.keySet().forEach(id -> CommittedObservation.register(
                        () -> telemetry.increment(Telemetry.Count.BUCKET_LEASE_RENEW_SUCCESS)));
            }
            return results;
        });
    }

    private void renewalFailed(int id, long epoch) {
        telemetry.increment(Telemetry.Count.BUCKET_LEASE_RENEW_FAILURE);
        if (telemetry.logging()) {
            telemetry.event("bucket_renewal_failed", "bucketId", id, "bucketEpoch", epoch);
        }
    }

    private BucketOwnershipResult renewGrant(int id, BrokerSession session, long expectedEpoch) {
        validateEpoch(expectedEpoch);
        return change(id, session, (current, now) -> {
            if (!owned(current, session, expectedEpoch, now)) {
                return rejected(current, "OWNERSHIP_EXPIRED_OR_CHANGED");
            }
            long expiry;
            try {
                expiry = Math.max(current.getLeaseExpireAt().toEpochMilli(), Math.addExact(now, durationMillis));
            } catch (ArithmeticException ex) {
                return rejected(current, "LEASE_OVERFLOW");
            }
            int changed = update(current, session.getBrokerId(), session.getInstanceId(), current.getEpoch(),
                    current.getState(), expiry, true);
            if (changed == 0 && !samePersisted(current, expiry)) {
                return rejected(bucket(id, false), "OWNERSHIP_EXPIRED_OR_CHANGED");
            }
            if (telemetry.enabled()) {
                CommittedObservation.register(() -> telemetry.increment(Telemetry.Count.BUCKET_LEASE_RENEW_SUCCESS));
            }
            return confirmGrant(id);
        });
    }

    @Override
    public BucketOwnershipResult release(int id, BrokerSession session, long expectedEpoch) {
        validateEpoch(expectedEpoch);
        return change(id, session, (current, now) -> {
            if (!owned(current, session, expectedEpoch, now)) {
                return rejected(current, "OWNERSHIP_EXPIRED_OR_CHANGED");
            }
            int changed = update(current, current.getOwnerBrokerId(), current.getOwnerInstanceId(),
                    current.getEpoch(), "RECOVERING", now, true);
            return changed == 1 ? applied(bucket(id, false)) : rejected(bucket(id, false), "OWNERSHIP_EXPIRED_OR_CHANGED");
        });
    }

    private BucketOwnershipResult grant(BucketData current, BrokerSession session, long now, boolean initial) {
        long expiry;
        long epoch;
        try {
            expiry = Math.addExact(now, durationMillis);
            epoch = Math.addExact(current.getEpoch(), 1);
        } catch (ArithmeticException ex) {
            return rejected(current, "OWNERSHIP_OVERFLOW");
        }
        int changed = update(current, session.getBrokerId(), session.getInstanceId(), epoch, "RECOVERING", expiry, initial);
        if (changed != 1) {
            return rejected(bucket(current.getId(), false), "OWNERSHIP_CHANGED");
        }
        return confirmGrant(current.getId());
    }

    private int update(BucketData old, String owner, String instance, long epoch, String state, long expiry,
                       boolean requireUnexpired) {
        return jdbc.update("UPDATE ast_buckets SET owner_broker_id=?,owner_instance_id=?,epoch=?,state=?,"
                        + "lease_expire_at_ms=?,updated_at_ms=" + NOW + " WHERE id=? AND owner_broker_id=? "
                        + "AND owner_instance_id <=> ? AND epoch=? AND state=? AND transfer_id <=> ? "
                        + "AND lease_expire_at_ms=? AND lease_expire_at_ms "
                        + (requireUnexpired ? ">" : "<=") + NOW,
                owner, instance, epoch, state, expiry, old.getId(), old.getOwnerBrokerId(),
                old.getOwnerInstanceId(), old.getEpoch(), old.getState(), old.getTransferId(),
                old.getLeaseExpireAt().toEpochMilli());
    }

    private BucketOwnershipResult confirmGrant(int id) {
        BucketData updated = bucket(id, false);
        if (updated.getLeaseExpireAt().toEpochMilli() <= databaseNow()) {
            return rejected(updated, "GRANT_EXPIRED");
        }
        return applied(updated);
    }

    private BucketOwnershipResult change(int id, BrokerSession session, Operation operation) {
        return change(id, session, false, operation);
    }

    private BucketOwnershipResult change(int id, BrokerSession session, boolean failover, Operation operation) {
        validateId(id);
        if (session == null || !session.belongsTo(source)) {
            throw new IllegalArgumentException("Session must belong to this data source");
        }
        if (!session.isValid()) {
            return rejected(getOwnership(id), "INVALID_SESSION");
        }
        return transactions.execute(status -> {
            List<Integer> members = jdbc.query("SELECT 1 FROM ast_brokers WHERE id=? AND instance_id=? "
                            + "AND status='ONLINE' " + (failover ? "AND failover_ready=TRUE AND drain_requested=FALSE AND heartbeat_at_ms>="
                            + NOW + "-10000 " : "") + "FOR SHARE", (row, index) -> row.getInt(1),
                    session.getBrokerId(), session.getInstanceId());
            BucketData current = bucket(id, true);
            if (members.isEmpty() || !session.isValid()) {
                return rejected(current, "SESSION_NOT_REGISTERED");
            }
            BucketOwnershipResult result = operation.apply(current, databaseNow());
            if ("GRANT_EXPIRED".equals(result.getReason()) || !session.isValid()) {
                status.setRollbackOnly();
                return rejected(current, "GRANT_EXPIRED".equals(result.getReason()) ? "GRANT_EXPIRED" : "INVALID_SESSION");
            }
            if (result.isApplied() && failover) {
                Integer healthy = jdbc.queryForObject("SELECT COUNT(*) FROM ast_brokers WHERE id=? AND instance_id=? "
                                + "AND status='ONLINE' AND failover_ready=TRUE AND drain_requested=FALSE AND heartbeat_at_ms>=" + NOW + "-10000",
                        Integer.class, session.getBrokerId(), session.getInstanceId());
                if (healthy == null || healthy != 1 || result.getOwnership().getLeaseExpireAt().toEpochMilli() <= databaseNow()) {
                    status.setRollbackOnly();
                    return rejected(current, "FAILOVER_HEALTH_OR_GRANT_EXPIRED");
                }
            }
            return result;
        });
    }

    private boolean hasPendingTransfer(int id) {
        return pendingTransfers(id) > 0;
    }

    private int pendingTransfers(int id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers WHERE bucket_id=? "
                + "AND status NOT IN ('COMPLETED','CANCELLED','ABORTED_FAILOVER')", Integer.class, id);
    }

    private boolean samePersisted(BucketData old, long expiry) {
        BucketData current = bucket(old.getId(), false);
        return matches(old, current) && current.getLeaseExpireAt().toEpochMilli() == expiry
                && expiry > databaseNow();
    }

    private boolean owned(BucketData bucket, BrokerSession session, long epoch, long now) {
        return bucket.getOwnerBrokerId().equals(session.getBrokerId())
                && Objects.equals(bucket.getOwnerInstanceId(), session.getInstanceId())
                && bucket.getEpoch() == epoch && bucket.getLeaseExpireAt().toEpochMilli() > now
                && List.of("ACTIVE", "RECOVERING", "DRAINING").contains(bucket.getState());
    }

    private boolean matches(BucketData a, BucketData b) {
        return a.getId() == b.getId() && Objects.equals(a.getOwnerBrokerId(), b.getOwnerBrokerId())
                && Objects.equals(a.getOwnerInstanceId(), b.getOwnerInstanceId()) && a.getEpoch() == b.getEpoch()
                && Objects.equals(a.getState(), b.getState()) && Objects.equals(a.getTransferId(), b.getTransferId())
                && Objects.equals(a.getLeaseExpireAt(), b.getLeaseExpireAt());
    }

    private long databaseNow() {
        return jdbc.queryForObject("SELECT " + NOW, Long.class);
    }

    private BucketData bucket(int id, boolean lock) {
        List<BucketData> rows = jdbc.query("SELECT * FROM ast_buckets WHERE id=?" + (lock ? " FOR UPDATE" : ""),
                this::mapBucket, id);
        if (rows.isEmpty()) {
            throw new NoSuchElementException("Bucket " + id);
        }
        return rows.get(0);
    }

    private BucketData mapBucket(ResultSet row, int index) throws SQLException {
        return new BucketData(row.getInt("id"), row.getString("owner_broker_id"), row.getString("state"),
                row.getString("transfer_id"), row.getLong("epoch"), row.getString("owner_instance_id"),
                Instant.ofEpochMilli(row.getLong("lease_expire_at_ms")), Instant.ofEpochMilli(row.getLong("updated_at_ms")));
    }

    private void validateId(int id) {
        if (id < 0) {
            throw new IllegalArgumentException("Bucket ID must be nonnegative");
        }
    }

    private void validateEpoch(long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("Epoch must be positive");
        }
    }

    private BucketOwnershipResult applied(BucketData bucket) {
        return new BucketOwnershipResult(true, bucket, null, Instant.ofEpochMilli(databaseNow()));
    }

    private BucketOwnershipResult rejected(BucketData bucket, String reason) {
        return new BucketOwnershipResult(false, bucket, reason, Instant.ofEpochMilli(databaseNow()));
    }

    @FunctionalInterface
    private interface Operation {
        BucketOwnershipResult apply(BucketData bucket, long now);
    }
}
