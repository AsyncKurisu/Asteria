package dev.asteria.storage;

import dev.asteria.common.metrics.Telemetry;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Locks and verifies a captured grant in the same transaction as its dependent writes. */
public final class BucketWriteGuard {
    private static final String NOW = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)";
    private final DataSource source;
    private final BrokerSession session;
    private final BucketAuthorization authorization;
    private final JdbcTemplate jdbc;
    private final Telemetry telemetry;

    public BucketWriteGuard(DataSource source, BrokerSession session, BucketAuthorization authorization) {
        this(source, session, authorization, Telemetry.OFF);
    }

    BucketWriteGuard(DataSource source, BrokerSession session, BucketAuthorization authorization, Telemetry telemetry) {
        this.telemetry = telemetry;
        this.source = Objects.requireNonNull(source, "source");
        this.session = Objects.requireNonNull(session, "session");
        this.authorization = Objects.requireNonNull(authorization, "authorization");
        if (!session.belongsTo(source)) {
            throw new IllegalArgumentException("Session belongs to a different data source");
        }
        jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(5);
    }

    public BucketWriteScope requireScope(int bucketId, boolean activeRequired) {
        BucketWriteScope scope = authorization.currentScope(bucketId).orElseThrow(() -> ownershipException(bucketId));
        String states = activeRequired ? "'ACTIVE'" : "'ACTIVE','DRAINING','RECOVERING'";
        Integer current = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets WHERE id=? AND owner_broker_id=? "
                        + "AND owner_instance_id=? AND epoch=? AND state IN (" + states + ") AND lease_expire_at_ms>" + NOW,
                Integer.class, bucketId, scope.getBrokerId(), scope.getInstanceId(), scope.getEpoch());
        if (!session.isValid() || !authorization.isLocallyCurrent(scope) || current == null || current != 1
                || !session.getBrokerId().equals(scope.getBrokerId())
                || !session.getInstanceId().equals(scope.getInstanceId())) {
            throw ownershipException(bucketId);
        }
        return scope;
    }

    public void requireSession() {
        requireMember(false, false);
    }

    private void requireMember(boolean root, boolean bucketFollows) {
        requireTransaction();
        if (!session.isValid()) {
            throw new BrokerFencedException("Broker session is no longer current");
        }
        List<Boolean> rows = jdbc.query("SELECT drain_requested FROM ast_brokers WHERE id=? AND instance_id=? "
                + "AND status='ONLINE' FOR SHARE", (row, index) -> row.getBoolean(1),
                session.getBrokerId(), session.getInstanceId());
        // For a Bucket write, checkGrant probes the same identity after both lock waits,
        // before any dependent writes. A standalone member check must probe here.
        if (rows.isEmpty() || (!bucketFollows && !session.isValid())) {
            throw new BrokerFencedException("Broker session is no longer current");
        }
        if (root && rows.get(0)) {
            throw new BrokerRetiringException();
        }
    }

    public void finishSession() {
        requireTransaction();
        if (!session.isValid()) {
            throw new BrokerFencedException("Broker session is no longer current");
        }
    }

    /** Serializes new root admission against a retirement request on the member row. */
    public void requireRootAdmission() {
        requireMember(true, false);
    }

    public void lock(BucketWriteScope scope, boolean activeRequired) {
        lock(scope, activeRequired, false);
    }

    void lock(BucketWriteScope scope, boolean activeRequired, boolean root) {
        try {
            requireMember(root, true);
        } catch (BrokerFencedException fenced) {
            rejected(scope);
            throw fenced;
        }
        checkLocal(scope);
        List<Integer> rows = jdbc.query("SELECT id FROM ast_buckets WHERE id=? FOR UPDATE",
                (row, index) -> row.getInt(1), scope.getBucketId());
        if (rows.isEmpty()) {
            throw new BrokerFencedException("Bucket no longer exists");
        }
        checkGrant(scope, activeRequired);
    }

    public void beforeCommit(BucketWriteScope scope, boolean activeRequired) {
        requireTransaction();
        checkLocal(scope);
        // The final grant check always verifies the identity after the database time check.
        checkGrant(scope, activeRequired);
    }

    private void checkLocal(BucketWriteScope scope) {
        if (scope == null || !session.getBrokerId().equals(scope.getBrokerId())
                || !session.getInstanceId().equals(scope.getInstanceId()) || !authorization.isLocallyCurrent(scope)) {
            rejected(scope);
            throw new BrokerFencedException("Bucket grant is no longer current locally");
        }
    }

    private void checkGrant(BucketWriteScope scope, boolean activeRequired) {
        String states = activeRequired ? "'ACTIVE'" : "'ACTIVE','DRAINING','RECOVERING'";
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets WHERE id=? AND owner_broker_id=? "
                + "AND owner_instance_id=? AND epoch=? AND state IN (" + states + ") AND lease_expire_at_ms>" + NOW,
                Integer.class, scope.getBucketId(), scope.getBrokerId(), scope.getInstanceId(), scope.getEpoch());
        if (count == null || count != 1 || !session.isValid() || !authorization.isLocallyCurrent(scope)) {
            rejected(scope);
            throw new BrokerFencedException("Bucket grant expired or changed");
        }
    }

    private void rejected(BucketWriteScope scope) {
        if (scope != null && telemetry != Telemetry.OFF) {
            telemetry.increment(Telemetry.Count.STALE_BROKER_WRITE_REJECTED);
            telemetry.event("broker_write_fenced", "bucketId", scope.getBucketId(), "bucketEpoch", scope.getEpoch());
        }
    }

    private void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.hasResource(source)) {
            throw new IllegalStateException("Bucket authorization requires the current data source transaction");
        }
    }

    /** Refreshes routing metadata after an operation lost its grant while waiting for a lock. */
    public BucketOwnershipException ownershipException(int bucketId) {
        String valid = "b.owner_instance_id IS NOT NULL AND b.owner_instance_id=m.instance_id "
                + "AND m.status='ONLINE' AND b.lease_expire_at_ms>" + NOW;
        List<BucketOwnershipException> rows = jdbc.query("SELECT CASE WHEN " + valid + " THEN b.owner_broker_id END,b.state,"
                + " CASE WHEN " + valid + " THEN m.http_address END,b.epoch,b.lease_expire_at_ms,"
                + " COALESCE((" + valid + "),FALSE) AS grant_valid,b.owner_instance_id "
                + "FROM ast_buckets b LEFT JOIN ast_brokers m ON m.id=b.owner_broker_id WHERE b.id=?",
                (row, index) -> {
                    String owner = row.getString(1);
                    boolean locallyInvalid = session.getBrokerId().equals(owner)
                            && session.getInstanceId().equals(row.getString(7)) && !session.isValid();
                    return new BucketOwnershipException(bucketId, locallyInvalid ? null : owner,
                            locallyInvalid ? null : row.getString(3), row.getString(2), row.getLong(4),
                            java.time.Instant.ofEpochMilli(row.getLong(5)), !locallyInvalid && row.getBoolean(6));
                }, bucketId);
        return rows.isEmpty() ? new BucketOwnershipException(bucketId, null, null, "MISSING") : rows.get(0);
    }
}
