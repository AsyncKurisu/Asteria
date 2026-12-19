package dev.asteria.storage;

import dev.asteria.common.json.Json;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

/** Low frequency rebalance coordination; never grants Bucket or execution ownership. */
public final class JdbcRebalanceStore {
    private static final String NOW = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)";
    private static final Set<String> ACTIVE = Set.of("QUEUED", "READY", "DRAINING", "RETRY_WAIT");
    private final DataSource source;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;

    public JdbcRebalanceStore(DataSource source) {
        this.source = Objects.requireNonNull(source, "DataSource required");
        jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(5);
        transactions = new TransactionTemplate(new DataSourceTransactionManager(source));
        transactions.setTimeout(10);
        transactions.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    /** Acquires an expired coordinator term, or reads back this Session's still valid term. */
    public RebalanceLease acquireLease(BrokerSession session, Duration duration) {
        requireSession(session);
        long millis = positiveMillis(duration);
        return transactions.execute(transaction -> {
            Map<String, Object> control = lockControl();
            Member member = lockMember(session, false);
            long now = now();
            if (!member.healthy(now) || !member.ready || member.retiring) {
                return null;
            }
            long epoch = number(control, "coordination_epoch");
            if (number(control, "lease_expire_at_ms") > now) {
                return matches(control, session, epoch) && finishCoordinatorChange(session, epoch, transaction)
                        ? lease(control) : null;
            }
            epoch = Math.incrementExact(epoch);
            long expires = Math.addExact(now, millis);
            jdbc.update("UPDATE ast_rebalance_control SET coordinator_broker_id=?,coordinator_instance_id=?,"
                            + "coordination_epoch=?,lease_expire_at_ms=? WHERE id=1",
                    session.getBrokerId(), session.getInstanceId(), epoch, expires);
            if (!finishCoordinatorChange(session, epoch, transaction)) {
                return null;
            }
            return new RebalanceLease(session.getBrokerId(), session.getInstanceId(), epoch, Instant.ofEpochMilli(expires));
        });
    }

    /** An expired term cannot be renewed, even if no successor has acquired it. */
    public boolean renewLease(BrokerSession session, long epoch, Duration duration) {
        requireSession(session);
        long millis = positiveMillis(duration);
        return Boolean.TRUE.equals(transactions.execute(transaction -> {
            Map<String, Object> control = lockControl();
            Member member = lockMember(session, false);
            long now = now();
            if (!matches(control, session, epoch) || number(control, "lease_expire_at_ms") <= now
                    || !member.healthy(now) || !member.ready || member.retiring) {
                return false;
            }
            int changed = jdbc.update("UPDATE ast_rebalance_control SET lease_expire_at_ms=? WHERE id=1 "
                            + "AND coordinator_broker_id=? AND coordinator_instance_id=? AND coordination_epoch=? "
                            + "AND lease_expire_at_ms>" + NOW,
                    Math.addExact(now, millis), session.getBrokerId(), session.getInstanceId(), epoch);
            return changed == 1 && finishCoordinatorChange(session, epoch, transaction);
        }));
    }

    /** Withdrawals remain safe after identity loss; advertising requires a current ONLINE Session. */
    public void setReady(BrokerSession session, boolean ready) {
        requireSource(session);
        if (!ready) {
            jdbc.update("UPDATE ast_brokers SET rebalance_ready=FALSE WHERE id=? AND instance_id=?",
                    session.getBrokerId(), session.getInstanceId());
            return;
        }
        requireSession(session);
        transactions.executeWithoutResult(transaction -> {
            Member member = lockMember(session);
            jdbc.update("UPDATE ast_brokers SET rebalance_ready=? WHERE id=? AND instance_id=?",
                    !member.retiring, session.getBrokerId(), session.getInstanceId());
            requireSession(session);
        });
    }

    /** Persists retirement once; repeated requests preserve the original request time. */
    public void requestDrain(BrokerSession session) {
        requireSession(session);
        transactions.executeWithoutResult(transaction -> {
            lockMember(session);
            jdbc.update("UPDATE ast_brokers SET drain_requested_at_ms=COALESCE(drain_requested_at_ms," + NOW
                            + "),drain_requested=TRUE,rebalance_ready=FALSE WHERE id=? AND instance_id=?",
                    session.getBrokerId(), session.getInstanceId());
            requireSession(session);
        });
    }

    /** Cancels retirement and explicitly restores the caller's current application/config readiness. */
    public void cancelDrain(BrokerSession session, boolean ready) {
        requireSession(session);
        transactions.executeWithoutResult(transaction -> {
            lockMember(session);
            jdbc.update("UPDATE ast_brokers SET drain_requested=FALSE,drain_requested_at_ms=NULL,rebalance_ready=? "
                    + "WHERE id=? AND instance_id=?", ready, session.getBrokerId(), session.getInstanceId());
            requireSession(session);
        });
    }

    /**
     * Observes membership and persists a minimal plan only after it remains stable.
     * Lock order is control then members in ID order. Bucket snapshots confer no authority;
     * a source must revalidate the exact persisted grant before beginning a handoff.
     */
    public boolean refreshPlan(BrokerSession session, long epoch, Duration stableDuration) {
        requireSession(session);
        long stableMillis = positiveMillis(stableDuration);
        return Boolean.TRUE.equals(transactions.execute(transaction -> {
            Map<String, Object> control = lockControl();
            List<Member> members = jdbc.query("SELECT * FROM ast_brokers ORDER BY id FOR SHARE", this::member);
            long now = now();
            Member coordinator = members.stream().filter(member -> member.matches(session)).findFirst().orElse(null);
            if (!matches(control, session, epoch) || number(control, "lease_expire_at_ms") <= now
                    || coordinator == null || !coordinator.healthy(now) || !coordinator.ready || coordinator.retiring) {
                return false;
            }
            List<Member> participating = members.stream()
                    .filter(member -> member.healthy(now) && (member.ready || member.retiring)).toList();
            List<Map<String, Object>> snapshot = new ArrayList<>();
            for (Member member : participating) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("brokerId", member.id);
                entry.put("instanceId", member.instance);
                entry.put("retiring", member.retiring);
                snapshot.add(entry);
            }
            String json = Json.write(snapshot);
            String signature = hash(json);
            if (!signature.equals(control.get("membership_signature"))) {
                jdbc.update("UPDATE ast_rebalance_control SET membership_signature=?,member_snapshot=?,stable_since_ms=?,"
                        + "blocked_reason='MEMBERSHIP_UNSTABLE' WHERE id=1", signature, json, now);
                invalidateUnstarted(signature, now);
                return finishCoordinatorChange(session, epoch, transaction);
            }
            if (control.get("stable_since_ms") == null || now < Math.addExact(number(control, "stable_since_ms"), stableMillis)) {
                return finishCoordinatorChange(session, epoch, transaction);
            }
            List<String> targets = participating.stream().filter(member -> !member.retiring).map(member -> member.id).toList();
            if (targets.isEmpty()) {
                jdbc.update("UPDATE ast_rebalance_control SET blocked_reason='NO_ELIGIBLE_TARGET' WHERE id=1");
                return finishCoordinatorChange(session, epoch, transaction);
            }
            persistPlan(control, members, targets, signature, now);
            return finishCoordinatorChange(session, epoch, transaction);
        }));
    }

    /** Reads the durable coordinator term, including its expiry, without acquiring authority. */
    public RebalanceLease currentLease() {
        return lease(jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1"));
    }

    /** Returns history as well as pending work so retries and cancellation remain observable. */
    public List<RebalanceIntent> intents() {
        return jdbc.query("SELECT * FROM ast_rebalance_intents ORDER BY bucket_id,created_at_ms,id", this::intent);
    }

    /** Reads the current Session's persisted retirement request. */
    public boolean isDraining(BrokerSession session) {
        requireSession(session);
        List<Boolean> values = jdbc.query("SELECT drain_requested FROM ast_brokers WHERE id=? AND instance_id=? AND status='ONLINE'",
                (row, index) -> row.getBoolean(1), session.getBrokerId(), session.getInstanceId());
        if (values.size() != 1 || !session.isValid()) {
            throw new BrokerFencedException("Broker session is no longer current");
        }
        return values.get(0);
    }

    /**
     * Reserves a paced batch within global migration capacity. Bucket snapshots confer no
     * ownership: the source must revalidate its actual grant before starting each reservation.
     */
    public List<RebalanceIntent> reserveReady(BrokerSession session, long epoch, RebalanceMigrationPolicy policy) {
        requireSession(session);
        Objects.requireNonNull(policy, "Migration policy required");
        policy.validateBucketCount(jdbc.queryForObject("SELECT bucket_count FROM ast_cluster_config WHERE id=1", Integer.class));
        return transactions.execute(transaction -> {
            Map<String, Object> control = lockControl();
            long time = now();
            String membership = lockMembershipSignature(jdbc);
            time = now();
            if (!matches(control, session, epoch) || number(control, "lease_expire_at_ms") <= time
                    || !membership.equals(control.get("membership_signature"))
                    || !membership.equals(control.get("layout_key"))
                    || !finishCoordinatorChange(session, epoch, transaction)
                    || time < number(control, "next_batch_at_ms")) {
                return List.of();
            }
            int occupied = jdbc.queryForObject("SELECT (SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING') "
                    + "+ (SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY')", Integer.class);
            int available = Math.min(policy.getBatchSize(), policy.getMaxConcurrentMigrations() - occupied);
            if (available <= 0) {
                return List.of();
            }
            List<RebalanceIntent> candidates = jdbc.query("SELECT * FROM ast_rebalance_intents WHERE status IN ('QUEUED','RETRY_WAIT') "
                    + "AND next_retry_at_ms<=? ORDER BY bucket_id LIMIT ?", this::intent, time, available);
            List<RebalanceIntent> reserved = new ArrayList<>();
            for (RebalanceIntent candidate : candidates) {
                RebalanceIntent current = jdbc.queryForObject("SELECT * FROM ast_rebalance_intents WHERE id=? FOR UPDATE", this::intent, candidate.getId());
                if (current == null || !Set.of("QUEUED", "RETRY_WAIT").contains(current.getStatus())) {
                    continue;
                }
                if (current.getAttemptCount() >= policy.getMaxMigrationAttempts()) {
                    jdbc.update("UPDATE ast_rebalance_intents SET status='FAILED',blocked_reason='ATTEMPTS_EXHAUSTED',updated_at_ms=? WHERE id=?", time, current.getId());
                } else if (!membership.equals(current.getLayoutKey()) || !readyGrant(current)) {
                    jdbc.update("UPDATE ast_rebalance_intents SET status='CANCELLED',blocked_reason='OBSOLETE_PLAN',updated_at_ms=? WHERE id=?", time, current.getId());
                } else {
                    jdbc.update("UPDATE ast_rebalance_intents SET status='READY',blocked_reason=NULL,updated_at_ms=? WHERE id=?", time, current.getId());
                    reserved.add(jdbc.queryForObject("SELECT * FROM ast_rebalance_intents WHERE id=?", this::intent, current.getId()));
                }
            }
            if (!reserved.isEmpty()) {
                jdbc.update("UPDATE ast_rebalance_control SET next_batch_at_ms=? WHERE id=1", Math.addExact(time, policy.getMigrationIntervalMillis()));
            }
            return finishCoordinatorChange(session, epoch, transaction) ? List.copyOf(reserved) : List.of();
        });
    }

    private boolean readyGrant(RebalanceIntent intent) {
        int valid = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets b JOIN ast_brokers s ON s.id=b.owner_broker_id "
                        + "JOIN ast_brokers t ON t.id=? WHERE b.id=? AND b.owner_broker_id=? AND b.owner_instance_id=? AND b.epoch=? "
                        + "AND b.state='ACTIVE' AND b.transfer_id IS NULL AND b.lease_expire_at_ms>" + NOW
                        + " AND s.instance_id=b.owner_instance_id AND s.status='ONLINE' AND s.heartbeat_at_ms>=" + NOW + "-10000 "
                        + "AND (s.rebalance_ready=TRUE OR s.drain_requested=TRUE) AND t.instance_id=? AND t.status='ONLINE' "
                        + "AND t.rebalance_ready=TRUE AND t.drain_requested=FALSE AND t.heartbeat_at_ms>=" + NOW + "-10000",
                Integer.class, intent.getTargetBrokerId(), intent.getBucketId(), intent.getSourceBrokerId(), intent.getSourceInstanceId(),
                intent.getSourceEpoch(), intent.getTargetInstanceId());
        return valid == 1;
    }

    /** Shared sorted member locks and signature for reservation and source admission. */
    static String lockMembershipSignature(JdbcTemplate jdbc) {
        List<Map<String, Object>> snapshot = new ArrayList<>();
        List<Map<String, Object>> members = jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id FOR SHARE");
        long time = jdbc.queryForObject("SELECT " + NOW, Long.class);
        for (Map<String, Object> member : members) {
            boolean retiring = Boolean.TRUE.equals(member.get("drain_requested"));
            if (member.get("instance_id") != null && "ONLINE".equals(member.get("status"))
                    && number(member, "heartbeat_at_ms") >= time - 10000
                    && (Boolean.TRUE.equals(member.get("rebalance_ready")) || retiring)) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("brokerId", member.get("id"));
                entry.put("instanceId", member.get("instance_id"));
                entry.put("retiring", retiring);
                snapshot.add(entry);
            }
        }
        return hash(Json.write(snapshot));
    }

    private void persistPlan(Map<String, Object> control, List<Member> members, List<String> targets,
                             String layoutKey, long now) {
        Map<String, Member> memberById = new HashMap<>();
        members.forEach(member -> memberById.put(member.id, member));
        Map<Integer, String> owners = new LinkedHashMap<>();
        Map<Integer, Map<String, Object>> buckets = new LinkedHashMap<>();
        Set<Integer> blocked = new HashSet<>();
        for (Map<String, Object> bucket : jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id")) {
            int id = ((Number) bucket.get("id")).intValue();
            String owner = (String) bucket.get("owner_broker_id");
            owners.put(id, owner);
            buckets.put(id, bucket);
            Member member = memberById.get(owner);
            if (!validSourceGrant(bucket, member, now) || !"ACTIVE".equals(bucket.get("state"))
                    || bucket.get("transfer_id") != null) {
                blocked.add(id);
            }
        }
        Map<Integer, String> pending = new HashMap<>();
        Map<String, Map<String, Object>> transfers = new HashMap<>();
        for (Map<String, Object> transfer : jdbc.queryForList("SELECT * FROM ast_bucket_transfers WHERE id IN "
                + "(SELECT transfer_id FROM ast_rebalance_intents WHERE status='DRAINING' AND transfer_id IS NOT NULL)")) {
            transfers.put((String) transfer.get("id"), transfer);
        }
        // Previous layouts' terminal history cannot affect this layout's retry periods.
        List<RebalanceIntent> relevant = jdbc.query("SELECT * FROM ast_rebalance_intents "
                + "WHERE active_bucket_id IS NOT NULL OR layout_key=? ORDER BY bucket_id,created_at_ms,id", this::intent, layoutKey);
        // Handoff commits owner, epoch and COMPLETED together. Under READ COMMITTED
        // the two reads can straddle that commit. Defer the whole plan before any
        // cancellations or quota calculations. The next refresh sees the new grant.
        for (RebalanceIntent intent : relevant) {
            if ("COMPLETED".equals(intent.getStatus()) && sameSourceGrant(buckets.get(intent.getBucketId()), intent)) {
                return;
            }
        }
        for (RebalanceIntent intent : relevant) {
            Map<String, Object> bucket = buckets.get(intent.getBucketId());
            Member sourceMember = memberById.get(intent.getSourceBrokerId());
            Member target = memberById.get(intent.getTargetBrokerId());
            boolean sameSource = sameSourceGrant(bucket, intent);
            boolean valid = layoutKey.equals(intent.getLayoutKey()) && sameSource
                    && validSourceGrant(bucket, sourceMember, now) && coherentPendingState(intent, bucket, transfers)
                    && target != null
                    && target.ready && !target.retiring && target.healthy(now)
                    && Objects.equals(target.instance, intent.getTargetInstanceId());
            if (ACTIVE.contains(intent.getStatus())) {
                if (valid) {
                    pending.put(intent.getBucketId(), intent.getTargetBrokerId());
                } else if (!"DRAINING".equals(intent.getStatus())) {
                    jdbc.update("UPDATE ast_rebalance_intents SET status='CANCELLED',blocked_reason='OBSOLETE_PLAN',updated_at_ms=? "
                                    + "WHERE id=? AND status=? AND source_epoch=? AND transfer_id <=> ?",
                            now, intent.getId(), intent.getStatus(), intent.getSourceEpoch(), intent.getTransferId());
                    if (sameSource && layoutKey.equals(intent.getLayoutKey())) {
                        blocked.add(intent.getBucketId());
                    }
                } else {
                    jdbc.update("UPDATE ast_rebalance_intents SET blocked_reason='OBSOLETE_PLAN',updated_at_ms=? "
                                    + "WHERE id=? AND status='DRAINING' AND source_epoch=? AND transfer_id <=> ?",
                            now, intent.getId(), intent.getSourceEpoch(), intent.getTransferId());
                    blocked.add(intent.getBucketId());
                }
            }
            // Terminal records are retry-period tombstones. They do not pin a new source grant.
            if (sameSource && layoutKey.equals(intent.getLayoutKey()) && !ACTIVE.contains(intent.getStatus())) {
                blocked.add(intent.getBucketId());
            }
        }
        Map<Integer, String> layout = RebalancePlanner.plan(owners, targets, pending, blocked);
        long generation = number(control, "plan_generation");
        if (!layoutKey.equals(control.get("layout_key"))) {
            generation = Math.incrementExact(generation);
        }
        jdbc.update("UPDATE ast_rebalance_control SET plan_generation=?,layout_key=?,target_layout=?,blocked_reason=? WHERE id=1",
                generation, layoutKey, Json.write(layout), blocked.isEmpty() ? null : "BUCKETS_BLOCKED");
        for (var entry : layout.entrySet()) {
            int id = entry.getKey();
            if (blocked.contains(id) || pending.containsKey(id) || Objects.equals(entry.getValue(), owners.get(id))) {
                continue;
            }
            Map<String, Object> bucket = buckets.get(id);
            Member target = memberById.get(entry.getValue());
            int existing = jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_intents WHERE layout_key=? AND bucket_id=? "
                            + "AND source_broker_id=? AND source_instance_id=? AND source_epoch=?", Integer.class,
                    layoutKey, id, owners.get(id), bucket.get("owner_instance_id"), number(bucket, "epoch"));
            if (existing == 0) {
                jdbc.update("""
                        INSERT INTO ast_rebalance_intents(id,plan_generation,layout_key,bucket_id,source_broker_id,
                            source_instance_id,source_epoch,target_broker_id,target_instance_id,status,created_at_ms,updated_at_ms)
                        VALUES(?,?,?,?,?,?,?,?,?,'QUEUED',?,?)
                        """, UUID.randomUUID().toString(), generation, layoutKey, id, owners.get(id),
                        bucket.get("owner_instance_id"), number(bucket, "epoch"), target.id, target.instance, now, now);
            }
        }
    }

    private void invalidateUnstarted(String layoutKey, long now) {
        jdbc.update("UPDATE ast_rebalance_intents SET status='CANCELLED',blocked_reason='OBSOLETE_PLAN',updated_at_ms=? "
                + "WHERE layout_key<>? AND status IN ('QUEUED','READY','RETRY_WAIT')", now, layoutKey);
        jdbc.update("UPDATE ast_rebalance_intents SET blocked_reason='OBSOLETE_PLAN',updated_at_ms=? "
                + "WHERE layout_key<>? AND status='DRAINING'", now, layoutKey);
    }

    private Map<String, Object> lockControl() {
        return jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1 FOR UPDATE");
    }

    private Member lockMember(BrokerSession session) {
        return lockMember(session, true);
    }

    private Member lockMember(BrokerSession session, boolean exclusive) {
        List<Member> members = jdbc.query("SELECT * FROM ast_brokers WHERE id=? AND instance_id=? AND status='ONLINE' "
                        + (exclusive ? "FOR UPDATE" : "FOR SHARE"),
                this::member, session.getBrokerId(), session.getInstanceId());
        requireSession(session);
        if (members.isEmpty()) {
            throw new BrokerFencedException("Broker Session is no longer current");
        }
        return members.get(0);
    }

    private static boolean sameSourceGrant(Map<String, Object> bucket, RebalanceIntent intent) {
        return bucket != null && Objects.equals(bucket.get("owner_broker_id"), intent.getSourceBrokerId())
                && Objects.equals(bucket.get("owner_instance_id"), intent.getSourceInstanceId())
                && number(bucket, "epoch") == intent.getSourceEpoch();
    }

    private boolean validSourceGrant(Map<String, Object> bucket, Member member, long now) {
        return bucket != null && member != null && member.healthy(now) && (member.ready || member.retiring)
                && Objects.equals(member.instance, bucket.get("owner_instance_id"))
                && number(bucket, "lease_expire_at_ms") > now;
    }

    private boolean coherentPendingState(RebalanceIntent intent, Map<String, Object> bucket,
                                         Map<String, Map<String, Object>> transfers) {
        if (!"DRAINING".equals(intent.getStatus())) {
            return "ACTIVE".equals(bucket.get("state")) && bucket.get("transfer_id") == null
                    && intent.getTransferId() == null;
        }
        Map<String, Object> transfer = transfers.get(intent.getTransferId());
        return "DRAINING".equals(bucket.get("state")) && intent.getTransferId() != null
                && intent.getTransferId().equals(bucket.get("transfer_id")) && transfer != null
                && "DRAINING".equals(transfer.get("status")) && "AUTO".equals(transfer.get("origin"))
                && intent.getId().equals(transfer.get("intent_id"))
                && number(transfer, "bucket_id") == intent.getBucketId()
                && intent.getSourceBrokerId().equals(transfer.get("source_broker_id"))
                && intent.getTargetBrokerId().equals(transfer.get("target_broker_id"))
                && number(transfer, "source_epoch") == intent.getSourceEpoch();
    }

    /** Fresh database-time guard shared by every successful coordinator mutation branch. */
    private boolean finishCoordinatorChange(BrokerSession session, long epoch, TransactionStatus transaction) {
        requireSession(session);
        int authorized = jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_control c JOIN ast_brokers b "
                        + "ON b.id=c.coordinator_broker_id AND b.instance_id=c.coordinator_instance_id "
                        + "WHERE c.id=1 AND c.coordinator_broker_id=? AND c.coordinator_instance_id=? "
                        + "AND c.coordination_epoch=? AND c.lease_expire_at_ms>" + NOW
                        + " AND b.status='ONLINE' AND b.rebalance_ready=TRUE AND b.drain_requested=FALSE "
                        + "AND b.heartbeat_at_ms>=" + NOW + "-10000",
                Integer.class, session.getBrokerId(), session.getInstanceId(), epoch);
        requireSession(session);
        if (authorized != 1) {
            transaction.setRollbackOnly();
            return false;
        }
        return true;
    }

    private RebalanceLease lease(Map<String, Object> control) {
        if (control.get("coordinator_broker_id") == null) {
            return null;
        }
        return new RebalanceLease((String) control.get("coordinator_broker_id"),
                (String) control.get("coordinator_instance_id"), number(control, "coordination_epoch"),
                Instant.ofEpochMilli(number(control, "lease_expire_at_ms")));
    }

    private boolean matches(Map<String, Object> control, BrokerSession session, long epoch) {
        return epoch > 0 && number(control, "coordination_epoch") == epoch
                && Objects.equals(control.get("coordinator_broker_id"), session.getBrokerId())
                && Objects.equals(control.get("coordinator_instance_id"), session.getInstanceId());
    }

    private void requireSource(BrokerSession session) {
        if (session == null || !session.belongsTo(source)) {
            throw new IllegalArgumentException("Session must belong to this DataSource");
        }
    }

    private void requireSession(BrokerSession session) {
        requireSource(session);
        if (!session.isValid()) {
            throw new BrokerFencedException("Current Broker Session required");
        }
    }

    private long now() {
        return jdbc.queryForObject("SELECT " + NOW, Long.class);
    }

    private static long number(Map<String, Object> row, String key) {
        return ((Number) row.get(key)).longValue();
    }

    private static long positiveMillis(Duration duration) {
        Objects.requireNonNull(duration, "Duration required");
        try {
            long millis = duration.toMillis();
            if (millis <= 0) {
                throw new IllegalArgumentException("Duration must be at least one millisecond");
            }
            return millis;
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Duration exceeds millisecond range", overflow);
        }
    }

    private static String hash(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    private Member member(ResultSet row, int index) throws SQLException {
        return new Member(row.getString("id"), row.getString("instance_id"), row.getString("status"),
                row.getLong("heartbeat_at_ms"), row.getBoolean("rebalance_ready"), row.getBoolean("drain_requested"));
    }

    private RebalanceIntent intent(ResultSet row, int index) throws SQLException {
        return new RebalanceIntent(row.getString("id"), row.getLong("plan_generation"), row.getString("layout_key"),
                row.getInt("bucket_id"), row.getString("source_broker_id"), row.getString("source_instance_id"),
                row.getLong("source_epoch"), row.getString("target_broker_id"), row.getString("target_instance_id"),
                row.getString("status"), row.getInt("attempt_count"), row.getLong("next_retry_at_ms"),
                row.getString("blocked_reason"), row.getString("transfer_id"));
    }

    private static final class Member {
        private final String id;
        private final String instance;
        private final String status;
        private final long heartbeat;
        private final boolean ready;
        private final boolean retiring;

        private Member(String id, String instance, String status, long heartbeat, boolean ready, boolean retiring) {
            this.id = id;
            this.instance = instance;
            this.status = status;
            this.heartbeat = heartbeat;
            this.ready = ready;
            this.retiring = retiring;
        }

        private boolean healthy(long now) {
            return instance != null && "ONLINE".equals(status) && heartbeat >= now - 10000;
        }

        private boolean matches(BrokerSession session) {
            return id.equals(session.getBrokerId()) && Objects.equals(instance, session.getInstanceId());
        }
    }
}
