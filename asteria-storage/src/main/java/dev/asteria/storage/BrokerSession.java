package dev.asteria.storage;

import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;

/** One explicitly opened Broker instance, backed by the existing stable-identity lock. */
public final class BrokerSession implements AutoCloseable {
    private final DataSource source;
    private final String brokerId;
    private final String instanceId;
    private final BrokerIdentityLock identity;
    private volatile boolean closed;
    private volatile boolean invalid;
    private final java.util.List<java.util.function.BooleanSupplier> closeGuards = new java.util.ArrayList<>();

    BrokerSession(DataSource source, String brokerId, String instanceId, BrokerIdentityLock identity) {
        this.source = source;
        this.brokerId = brokerId;
        this.instanceId = instanceId;
        this.identity = identity;
    }

    public String getBrokerId() {
        return brokerId;
    }

    public String getInstanceId() {
        return instanceId;
    }

    /** Identity loss is permanent for this session; a new session must be explicitly opened. */
    public boolean isValid() {
        if (closed || invalid) {
            return false;
        }
        if (!identity.isValid()) {
            invalid = true;
            return false;
        }
        return true;
    }

    boolean belongsTo(DataSource candidate) {
        return source == candidate;
    }

    /** Prevents identity release while a registered database writer can still be running. */
    public synchronized void guardClose(java.util.function.BooleanSupplier safeToClose) {
        if (closed) {
            throw new IllegalStateException("Broker session is already closed");
        }
        closeGuards.add(java.util.Objects.requireNonNull(safeToClose));
    }

    /** Marks only this instance offline, then releases its stable ID; Bucket leases are untouched. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        if (closeGuards.stream().anyMatch(guard -> !guard.getAsBoolean())) {
            throw new IllegalStateException("Broker database writers are still running");
        }
        closed = true;
        JdbcTemplate jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(5);
        try {
            jdbc.update("""
                    UPDATE ast_brokers SET status='OFFLINE',failover_ready=FALSE,rebalance_ready=FALSE,
                        heartbeat_at_ms=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)
                    WHERE id=? AND instance_id=?
                    """, brokerId, instanceId);
        } finally {
            identity.close();
        }
    }
}
