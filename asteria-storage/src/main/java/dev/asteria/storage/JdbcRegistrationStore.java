package dev.asteria.storage;

import dev.asteria.common.json.Json;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;

/** MySQL registration catalog. A registration and its Broker presence commit together. */
public final class JdbcRegistrationStore implements RegistrationStore {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final BrokerSession session;

    public JdbcRegistrationStore(DataSource source) {
        this(source, null);
    }

    public JdbcRegistrationStore(DataSource source, BrokerSession session) {
        if (session != null && !session.belongsTo(source)) {
            throw new IllegalArgumentException("Session belongs to a different data source");
        }
        this.session = session;
        jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(5);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
        transaction.setTimeout(10);
    }

    @Override
    public String register(String brokerId, WorkerRegistration worker, Instant receivedAt) {
        return transaction.execute(status -> {
            requireMember(brokerId);
            jdbc.update("""
                    INSERT INTO ast_applications(id, name) VALUES (?, ?)
                    ON DUPLICATE KEY UPDATE name = VALUES(name)
                    """, UUID.randomUUID().toString(), worker.getApplicationName());
            String appId = jdbc.queryForObject("SELECT id FROM ast_applications WHERE name=?",
                    String.class, worker.getApplicationName());
            // Establish and lock the Worker row before checking its immutable application association.
            jdbc.update("""
                    INSERT INTO ast_workers(worker_id, app_id, host, port, executors, tags,
                                            max_concurrency, queue_capacity)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON DUPLICATE KEY UPDATE worker_id=VALUES(worker_id)
                    """, worker.getWorkerId(), appId, worker.getHost(), worker.getPort(), Json.write(worker.getExecutorNames()),
                    Json.write(worker.getTags()), worker.getMaxConcurrency(), worker.getQueueCapacity());
            String existingApp = jdbc.queryForObject("SELECT app_id FROM ast_workers WHERE worker_id=? FOR UPDATE",
                    String.class, worker.getWorkerId());
            if (!appId.equals(existingApp)) {
                throw new IllegalArgumentException("Worker ID already belongs to another application");
            }
            jdbc.update("""
                    UPDATE ast_workers SET host=?, port=?, executors=?, tags=?, max_concurrency=?, queue_capacity=?
                    WHERE worker_id=?
                    """, worker.getHost(), worker.getPort(), Json.write(worker.getExecutorNames()), Json.write(worker.getTags()),
                    worker.getMaxConcurrency(), worker.getQueueCapacity(), worker.getWorkerId());
            jdbc.update("""
                    INSERT INTO ast_worker_presence(broker_id, worker_id, online, active_count,
                                                    queued_count, available_slots, received_at_ms, broker_instance_id)
                    VALUES (?, ?, TRUE, 0, 0, ?, ?, ?)
                    ON DUPLICATE KEY UPDATE online=TRUE, active_count=0, queued_count=0,
                                            available_slots=VALUES(available_slots), received_at_ms=VALUES(received_at_ms),
                                            broker_instance_id=VALUES(broker_instance_id)
                    """, brokerId, worker.getWorkerId(), worker.getQueueCapacity(), receivedAt.toEpochMilli(), instanceId());
            requireMember(brokerId);
            return appId;
        });
    }

    @Override
    public void heartbeat(String brokerId, String workerId, int active, int queued, int available, Instant receivedAt) {
        transaction.executeWithoutResult(status -> {
            requireMember(brokerId);
            int updated = jdbc.update("UPDATE ast_worker_presence SET online=TRUE,active_count=?,queued_count=?,"
                            + "available_slots=?,received_at_ms=? WHERE broker_id=? AND worker_id=? AND broker_instance_id <=> ?",
                    active, queued, available, receivedAt.toEpochMilli(), brokerId, workerId, instanceId());
            if (updated != 1) {
                throw new IllegalStateException("Worker must register before heartbeat");
            }
            requireMember(brokerId);
        });
    }

    @Override
    public void offline(String brokerId, String workerId, Instant receivedAt) {
        transaction.executeWithoutResult(status -> {
            requireMember(brokerId);
            jdbc.update("UPDATE ast_worker_presence SET online=FALSE,received_at_ms=? WHERE broker_id=? "
                            + "AND worker_id=? AND broker_instance_id <=> ?",
                    receivedAt.toEpochMilli(), brokerId, workerId, instanceId());
            requireMember(brokerId);
        });
    }

    @Override
    public void offlineBroker(String brokerId, Instant receivedAt) {
        transaction.executeWithoutResult(status -> {
            requireMember(brokerId);
            // Startup clears old presence while the new session's member row is locked.
            jdbc.update("UPDATE ast_worker_presence SET online=FALSE,received_at_ms=? WHERE broker_id=?",
                    receivedAt.toEpochMilli(), brokerId);
            requireMember(brokerId);
        });
    }

    private String instanceId() {
        return session == null ? null : session.getInstanceId();
    }

    private void requireMember(String brokerId) {
        if (session == null) {
            throw new BrokerFencedException("Broker session required for registration writes");
        }
        if (!session.getBrokerId().equals(brokerId) || !session.isValid()
                || jdbc.query("SELECT id FROM ast_brokers WHERE id=? AND instance_id=? AND status='ONLINE' FOR SHARE",
                    (row, index) -> row.getString(1), brokerId, session.getInstanceId()).isEmpty()
                || !session.isValid()) {
            throw new BrokerFencedException("Broker session is no longer current");
        }
    }

    @Override
    public Map<String, Boolean> enabledWorkers(List<String> workerIds) {
        if (workerIds.isEmpty()) {
            return Map.of();
        }
        String placeholders = String.join(",", Collections.nCopies(workerIds.size(), "?"));
        Map<String, Boolean> result = new HashMap<>();
        jdbc.query("SELECT worker_id, enabled FROM ast_workers WHERE worker_id IN (" + placeholders + ")",
                (org.springframework.jdbc.core.RowCallbackHandler) row ->
                        result.put(row.getString("worker_id"), row.getBoolean("enabled")), workerIds.toArray());
        return Map.copyOf(result);
    }

    @Override
    public void setEnabled(String workerId, boolean enabled) {
        transaction.executeWithoutResult(status -> {
            if (session == null) {
                throw new BrokerFencedException("Broker session required for Worker management");
            }
            requireMember(session.getBrokerId());
            List<String> found = jdbc.query("SELECT worker_id FROM ast_workers WHERE worker_id=? FOR UPDATE",
                    (row, index) -> row.getString("worker_id"), workerId);
            if (found.isEmpty()) {
                throw new NoSuchElementException("Worker not found: " + workerId);
            }
            jdbc.update("UPDATE ast_workers SET enabled=? WHERE worker_id=?", enabled, workerId);
            requireMember(session.getBrokerId());
        });
    }
}
