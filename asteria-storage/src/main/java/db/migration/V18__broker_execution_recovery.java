package db.migration;

import dev.asteria.storage.BucketAssignment;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HexFormat;
import java.util.UUID;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/**
 * Adds recoverable occurrence claims after validating the stopped P4-M3 database.
 *
 * <p>Coherent unfinished execution is retained verbatim. Validation is read only and
 * precedes the sole DDL statement; no ownership, execution or lease history is inferred.
 */
public class V18__broker_execution_recovery extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        Connection connection = context.getConnection();
        verifyStatuses(connection);
        verifyAssociations(connection);
        verifyAttempts(connection);
        verifyAuthorization(connection);
        verifyBuckets(connection);
        verifyTransfers(connection);
        verifyFeedback(connection);
        verifyBrokerIdentitiesStopped(connection);
        try (Statement statement = connection.createStatement()) {
            statement.execute("""
                    ALTER TABLE ast_occurrences
                        ADD COLUMN claim_epoch BIGINT NULL,
                        ADD CONSTRAINT chk_occurrence_claim_epoch_positive
                            CHECK (claim_epoch IS NULL OR claim_epoch > 0),
                        ADD CONSTRAINT chk_occurrence_claim_provenance
                            CHECK (status <> 'CLAIMED' OR claim_epoch IS NOT NULL),
                        ADD INDEX idx_occurrence_recovery (bucket_id,status,claim_epoch,id)
                    """);
        }
    }

    private void verifyStatuses(Connection connection) throws SQLException {
        reject(connection, """
                SELECT id,status FROM ast_runs WHERE status NOT IN
                    ('READY','DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','RETRY_WAIT','UNKNOWN','SUCCESS','FAILED')
                """, "Run status is invalid");
        reject(connection, """
                SELECT id,status FROM ast_jobs WHERE status NOT IN
                    ('WAITING','READY','DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','RETRY_WAIT','UNKNOWN','SUCCESS','FAILED','BLOCKED')
                """, "Job status is invalid");
        reject(connection, """
                SELECT id,status FROM ast_tasks WHERE status NOT IN
                    ('READY','DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','RETRY_WAIT','UNKNOWN','SUCCESS','FAILED','DEAD')
                """, "Task status is invalid");
        reject(connection, """
                SELECT id,status FROM ast_task_attempts WHERE status NOT IN
                    ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','UNKNOWN','SUCCESS','FAILED','TIMED_OUT','LOST')
                """, "Attempt status is invalid");
        reject(connection, "SELECT id,status FROM ast_occurrences WHERE status NOT IN ('WAITING','TRIGGERED')",
                "Occurrence is invalid or CLAIMED without recorded provenance");
        reject(connection, "SELECT id,status FROM ast_brokers WHERE status NOT IN ('ONLINE','OFFLINE')",
                "Broker status is invalid");
        reject(connection, """
                SELECT j.id,j.status FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id
                WHERE r.status IN ('SUCCESS','FAILED') AND j.status NOT IN ('SUCCESS','FAILED','BLOCKED')
                """, "Terminal Run hides unfinished Job");
        reject(connection, """
                SELECT t.id,t.status FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id
                WHERE j.status IN ('SUCCESS','FAILED','BLOCKED') AND t.status NOT IN ('SUCCESS','FAILED','DEAD')
                """, "Terminal Job hides unfinished Task");
        reject(connection, """
                SELECT j.id,j.status FROM ast_jobs j
                WHERE j.status NOT IN ('SUCCESS','FAILED','BLOCKED')
                    AND EXISTS (SELECT 1 FROM ast_tasks t WHERE t.job_id=j.id)
                    AND NOT EXISTS (SELECT 1 FROM ast_tasks t WHERE t.job_id=j.id
                        AND t.status NOT IN ('SUCCESS','FAILED','DEAD'))
                """, "Unfinished Job has only terminal Tasks");
        reject(connection, """
                SELECT r.id,r.status FROM ast_runs r
                WHERE r.status NOT IN ('SUCCESS','FAILED')
                    AND EXISTS (SELECT 1 FROM ast_jobs j WHERE j.run_id=r.id)
                    AND NOT EXISTS (SELECT 1 FROM ast_jobs j WHERE j.run_id=r.id
                        AND j.status NOT IN ('SUCCESS','FAILED','BLOCKED'))
                """, "Unfinished Run has only terminal Jobs");
        reject(connection, """
                SELECT a.id,a.status FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id
                WHERE a.status NOT IN ('SUCCESS','FAILED','TIMED_OUT','LOST')
                  AND (t.status IN ('SUCCESS','FAILED','DEAD','READY','RETRY_WAIT') OR a.attempt_no<>t.current_attempt_no)
                """, "Unfinished Attempt is hidden by its Task or is not current");
    }

    private void verifyAssociations(Connection connection) throws SQLException {
        reject(connection, """
                SELECT a.id,a.task_id FROM ast_task_attempts a LEFT JOIN ast_tasks t ON t.id=a.task_id
                WHERE t.id IS NULL
                """, "Attempt parent Task is missing");
        reject(connection, """
                SELECT t.id,t.job_id FROM ast_tasks t LEFT JOIN ast_jobs j ON j.id=t.job_id WHERE j.id IS NULL
                """, "Task parent Job is missing");
        reject(connection, """
                SELECT j.id,j.run_id FROM ast_jobs j LEFT JOIN ast_runs r ON r.id=j.run_id WHERE r.id IS NULL
                """, "Job parent Run is missing");
        reject(connection, """
                SELECT r.id,r.trigger_id FROM ast_runs r LEFT JOIN ast_trigger_revisions v
                  ON v.trigger_id=r.trigger_id AND v.revision=r.revision WHERE v.trigger_id IS NULL
                """, "Run published Trigger revision is missing");
        reject(connection, """
                SELECT r.id,r.workflow_id FROM ast_runs r LEFT JOIN ast_workflow_revisions v
                  ON v.workflow_id=r.workflow_id AND v.revision=r.workflow_revision
                WHERE (r.workflow_id IS NULL)<>(r.workflow_revision IS NULL)
                    OR (r.workflow_id IS NOT NULL AND v.workflow_id IS NULL)
                """, "Run published Workflow revision is missing");
        reject(connection, """
                SELECT s.id,s.trigger_id FROM ast_schedules s LEFT JOIN ast_trigger_revisions v
                  ON v.trigger_id=s.trigger_id AND v.revision=s.revision WHERE v.trigger_id IS NULL
                """, "Schedule published revision is missing");
        reject(connection, """
                SELECT o.id,o.schedule_id FROM ast_occurrences o LEFT JOIN ast_schedules s ON s.id=o.schedule_id
                WHERE s.id IS NULL OR (o.status='TRIGGERED' AND NOT EXISTS
                    (SELECT 1 FROM ast_runs r WHERE r.occurrence_id=o.id))
                """, "Occurrence association is incomplete");
        reject(connection, """
                SELECT r.id,r.occurrence_id FROM ast_runs r
                LEFT JOIN ast_occurrences o ON o.id=r.occurrence_id LEFT JOIN ast_schedules s ON s.id=o.schedule_id
                WHERE r.occurrence_id IS NOT NULL AND (o.id IS NULL OR o.status<>'TRIGGERED'
                    OR r.trigger_id<>s.trigger_id OR r.revision<>s.revision OR r.bucket_id<>o.bucket_id)
                """, "Run occurrence association is inconsistent");
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery("""
                SELECT t.id,t.execution_id,t.job_id,j.run_id FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id
                """)) {
            while (rows.next()) {
                String execution = rows.getString(2);
                requireUuid(execution, "Task executionId", rows.getString(1));
                if (execution.equals(rows.getString(1)) || execution.equals(rows.getString(3))
                        || execution.equals(rows.getString(4))) {
                    throw rejected("Task executionId reuses an association ID; id=" + rows.getString(1));
                }
            }
        }
    }

    private void verifyAttempts(Connection connection) throws SQLException {
        reject(connection, """
                SELECT t.id,t.current_attempt_no FROM ast_tasks t LEFT JOIN ast_task_attempts a ON a.task_id=t.id
                GROUP BY t.id,t.current_attempt_no HAVING t.current_attempt_no<>COALESCE(MAX(a.attempt_no),0)
                """, "Task current Attempt pointer is inconsistent");
        reject(connection, """
                SELECT t.id,t.status FROM ast_tasks t LEFT JOIN ast_task_attempts a
                    ON a.task_id=t.id AND a.attempt_no=t.current_attempt_no
                WHERE t.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','UNKNOWN')
                    AND (a.id IS NULL OR a.status IN ('SUCCESS','FAILED','TIMED_OUT','LOST')
                        OR t.status<>a.status OR t.worker_id IS NULL OR t.worker_id<>a.worker_id
                        OR a.finished_at_ms IS NOT NULL
                        OR NOT (a.cancel_requested_at_ms <=> t.cancel_requested_at_ms))
                """, "Active Task lacks a current unfinished Attempt and Worker");
        reject(connection, """
                SELECT t.id,t.worker_id FROM ast_tasks t JOIN ast_task_attempts a
                    ON a.task_id=t.id AND a.attempt_no=t.current_attempt_no
                WHERE t.worker_id IS NOT NULL AND t.worker_id<>a.worker_id
                """, "Task Worker mirror differs from current Attempt");
        reject(connection, """
                SELECT a.id,a.worker_id FROM ast_task_attempts a
                WHERE a.attempt_no<=0 OR TRIM(a.worker_id)='' OR a.lease_renew_seq<0
                    OR (a.fencing_token IS NULL)<>(a.lease_expire_at_ms IS NULL)
                    OR a.fencing_token<=0 OR a.lease_expire_at_ms<=a.dispatched_at_ms
                    OR (a.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','UNKNOWN')
                        AND (a.fencing_token IS NULL OR a.authorizing_bucket_epoch IS NULL))
                    OR (a.status='LOST' AND a.fencing_token IS NULL)
                """, "Attempt execution authorization is incomplete or invalid");
        reject(connection, """
                SELECT t.id,t.last_fencing_token FROM ast_tasks t LEFT JOIN ast_task_attempts a
                    ON a.task_id=t.id AND a.attempt_no=t.current_attempt_no
                WHERE t.last_fencing_token<0 OR (a.id IS NULL AND t.last_fencing_token<>0)
                    OR (a.status='LOST' AND t.last_fencing_token<=a.fencing_token
                        AND NOT (a.fencing_token=9223372036854775807
                            AND t.last_fencing_token=9223372036854775807))
                    OR (a.id IS NOT NULL AND a.status<>'LOST' AND t.last_fencing_token<>COALESCE(a.fencing_token,0))
                """, "Task fencing counter is inconsistent with current Attempt");
        reject(connection, """
                SELECT n.id,n.fencing_token FROM ast_task_attempts n JOIN ast_task_attempts p
                    ON p.task_id=n.task_id AND p.attempt_no<n.attempt_no
                WHERE p.fencing_token IS NOT NULL AND (n.fencing_token IS NULL OR n.fencing_token<=p.fencing_token)
                """, "Attempt fencing tokens are not increasing");
    }

    private void verifyAuthorization(Connection connection) throws SQLException {
        reject(connection, """
                SELECT r.id,r.owner_epoch FROM ast_runs r LEFT JOIN ast_buckets b ON b.id=r.bucket_id
                WHERE b.id IS NULL OR r.owner_epoch<1 OR r.owner_epoch>b.epoch
                    OR (r.status NOT IN ('SUCCESS','FAILED') AND
                        (r.owner_epoch IS NULL OR r.broker_id IS NULL OR TRIM(r.broker_id)=''))
                """, "Run Bucket authorization is missing or invalid");
        reject(connection, """
                SELECT a.id,a.authorizing_bucket_epoch FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id
                JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id
                WHERE a.authorizing_bucket_epoch<1
                    OR (a.authorizing_bucket_epoch IS NOT NULL AND
                        (r.owner_epoch IS NULL OR a.authorizing_bucket_epoch>r.owner_epoch))
                """, "Attempt authorization exceeds or lacks its Run authorization");
    }

    private void verifyBuckets(Connection connection) throws SQLException {
        int count;
        String initial;
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(
                "SELECT bucket_count,initial_brokers FROM ast_cluster_config WHERE id=1")) {
            if (!rows.next() || rows.getInt(1) <= 0) {
                throw rejected("Cluster configuration is missing or invalid");
            }
            count = rows.getInt(1);
            initial = rows.getString(2);
        }
        reject(connection, """
                SELECT id,initial_brokers FROM ast_cluster_config WHERE id<>1 OR bucket_count<=0
                    OR (initial_brokers IS NOT NULL AND
                        (JSON_TYPE(initial_brokers)<>'ARRAY' OR JSON_LENGTH(initial_brokers)=0))
                """, "Cluster configuration is invalid");
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(
                "SELECT COUNT(*),MIN(id),MAX(id) FROM ast_buckets")) {
            rows.next();
            if ((initial == null && rows.getLong(1) != 0) || (initial != null
                    && (rows.getLong(1) != count || rows.getInt(2) != 0 || rows.getInt(3) != count - 1))) {
                throw rejected("Bucket identities do not match the configured map");
            }
        }
        reject(connection, """
                SELECT id,state FROM ast_buckets WHERE state NOT IN ('ACTIVE','DRAINING','RECOVERING')
                    OR epoch<1 OR lease_expire_at_ms<0 OR updated_at_ms<0
                    OR (state<>'DRAINING' AND transfer_id IS NOT NULL)
                """, "Bucket ownership facts are invalid");
        reject(connection, """
                SELECT MIN(c.id),j.broker_id FROM ast_cluster_config c,
                    JSON_TABLE(c.initial_brokers,'$[*]' COLUMNS (broker_id VARCHAR(128) PATH '$')) j
                GROUP BY j.broker_id HAVING COUNT(*)>1
                """, "Initial Broker identities are duplicated");
        verifyBucketMapping(connection, "SELECT id,id,bucket_id FROM ast_schedules", count);
        verifyBucketMapping(connection, "SELECT id,id,bucket_id FROM ast_occurrences", count);
        verifyBucketMapping(connection, "SELECT id,COALESCE(occurrence_id,trigger_id),bucket_id FROM ast_runs", count);
        verifySessionUuids(connection, "SELECT id,instance_id FROM ast_brokers WHERE instance_id IS NOT NULL");
        verifySessionUuids(connection, "SELECT id,owner_instance_id FROM ast_buckets WHERE owner_instance_id IS NOT NULL");
    }

    private void verifyTransfers(Connection connection) throws SQLException {
        reject(connection, """
                SELECT t.id,t.status FROM ast_bucket_transfers t LEFT JOIN ast_buckets b ON b.id=t.bucket_id
                WHERE b.id IS NULL OR t.status NOT IN ('DRAINING','COMPLETED','CANCELLED','ABORTED_FAILOVER')
                    OR t.source_broker_id=t.target_broker_id OR t.source_epoch<1 OR t.source_epoch>b.epoch
                    OR (t.status='DRAINING' AND (t.source_epoch IS NULL OR t.source_epoch<>b.epoch
                        OR t.source_broker_id<>b.owner_broker_id OR b.state<>'DRAINING'
                        OR b.transfer_id IS NULL OR b.transfer_id<>t.id OR t.finished_at_ms IS NOT NULL))
                    OR (t.status<>'DRAINING' AND t.finished_at_ms IS NULL)
                """, "Transfer history or pending ownership facts are inconsistent");
        reject(connection, """
                SELECT b.id,b.transfer_id FROM ast_buckets b LEFT JOIN ast_bucket_transfers t ON t.id=b.transfer_id
                WHERE b.state='DRAINING' AND (t.id IS NULL OR t.status<>'DRAINING' OR t.bucket_id<>b.id)
                """, "DRAINING Bucket lacks its matching pending transfer");
    }

    private void verifyFeedback(Connection connection) throws SQLException {
        reject(connection, """
                SELECT r.id,r.feedback_completed_at_ms FROM ast_runs r JOIN ast_occurrences o ON o.id=r.occurrence_id
                JOIN ast_schedules s ON s.id=o.schedule_id
                WHERE r.status IN ('SUCCESS','FAILED') AND r.schedule_feedback_consumed=FALSE
                    AND s.type='FIXED_DELAY' AND (r.finished_at_ms IS NULL OR r.feedback_completed_at_ms IS NULL)
                """, "Terminal fixed-delay feedback lacks a proven completion timestamp");
    }

    private void verifyBrokerIdentitiesStopped(Connection connection) throws Exception {
        String query = """
                SELECT id FROM ast_brokers UNION SELECT owner_broker_id FROM ast_buckets
                UNION SELECT broker_id FROM ast_runs WHERE broker_id IS NOT NULL
                UNION SELECT source_broker_id FROM ast_bucket_transfers
                UNION SELECT target_broker_id FROM ast_bucket_transfers
                UNION SELECT j.broker_id FROM ast_cluster_config c,
                    JSON_TABLE(c.initial_brokers,'$[*]' COLUMNS (broker_id VARCHAR(128) PATH '$')) j
                """;
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query);
                PreparedStatement used = connection.prepareStatement("SELECT IS_USED_LOCK(?)")) {
            while (rows.next()) {
                String broker = rows.getString(1);
                if (broker == null || broker.isBlank() || !broker.equals(broker.strip()) || broker.length() > 128) {
                    throw rejected("Broker identity is invalid");
                }
                String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(broker.getBytes(StandardCharsets.UTF_8)));
                used.setString(1, "asteria:broker:" + digest.substring(0, 48));
                try (ResultSet lock = used.executeQuery()) {
                    lock.next();
                    lock.getLong(1);
                    if (!lock.wasNull()) {
                        throw rejected("Broker identity is still running: " + broker);
                    }
                }
            }
        }
    }

    private void verifyBucketMapping(Connection connection, String query, int count) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
            while (rows.next()) {
                if (rows.getInt(3) != BucketAssignment.bucketFor(rows.getString(2), count)) {
                    throw rejected("Resource Bucket mapping is invalid; id=" + rows.getString(1));
                }
            }
        }
    }

    private void verifySessionUuids(Connection connection, String query) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
            while (rows.next()) {
                requireUuid(rows.getString(2), "Broker instanceId", rows.getString(1));
            }
        }
    }

    private void requireUuid(String value, String kind, String id) {
        try {
            if (value == null || !UUID.fromString(value).toString().equals(value)) {
                throw new IllegalArgumentException("Noncanonical UUID");
            }
        } catch (IllegalArgumentException invalid) {
            throw rejected(kind + " is invalid; id=" + id);
        }
    }

    private void reject(Connection connection, String query, String reason) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query + " LIMIT 1")) {
            if (rows.next()) {
                throw rejected(reason + "; id=" + rows.getString(1) + ", value=" + rows.getString(2));
            }
        }
    }

    private IllegalStateException rejected(String reason) {
        return new IllegalStateException("P4-M4 upgrade rejected before DDL: " + reason);
    }
}
