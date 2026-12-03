package db.migration;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.PreparedStatement;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import dev.asteria.storage.BucketAssignment;
import java.util.UUID;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Adds explicit failover readiness only after validating the stopped P4-M2 database. */
public class V17__broker_failover_contract extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        Connection connection = context.getConnection();
        verifyTerminalExecutions(connection);
        verifyAssociations(connection);
        verifyExecutionIdentities(connection);
        verifyCurrentAttempts(connection);
        verifyTokens(connection);
        verifyBuckets(connection);
        verifyBrokerLocks(connection);
        verifyFeedback(connection);
        verifyOwnershipFacts(connection);
        execute(connection, "ALTER TABLE ast_brokers ADD COLUMN failover_ready BOOLEAN NOT NULL DEFAULT FALSE, ADD INDEX idx_broker_failover_health (failover_ready,status,heartbeat_at_ms,id)");
    }

    private void verifyFeedback(Connection connection) throws SQLException {
        rejectRows(connection, """
                SELECT r.id,r.feedback_completed_at_ms FROM ast_runs r
                JOIN ast_occurrences o ON o.id=r.occurrence_id
                JOIN ast_schedules s ON s.id=o.schedule_id
                WHERE r.schedule_feedback_consumed=FALSE AND s.type='FIXED_DELAY'
                  AND (r.finished_at_ms IS NULL OR r.feedback_completed_at_ms IS NULL) LIMIT 1
                """, "Pending fixed-delay feedback lacks its proven completion timestamp");
    }

    private void verifyOwnershipFacts(Connection connection) throws SQLException {
        rejectRows(connection, """
                SELECT id,epoch FROM ast_buckets
                WHERE epoch<1 OR lease_expire_at_ms<0 OR updated_at_ms<0
                    OR owner_broker_id<>TRIM(owner_broker_id) OR CHAR_LENGTH(owner_broker_id)>128 LIMIT 1
                """, "Bucket ownership facts are invalid");
        rejectRows(connection, """
                SELECT id,owner_epoch FROM ast_runs WHERE owner_epoch<1 LIMIT 1
                """, "Run authorizing epoch is invalid");
        rejectRows(connection, """
                SELECT id,authorizing_bucket_epoch FROM ast_task_attempts
                WHERE authorizing_bucket_epoch<1 LIMIT 1
                """, "Attempt authorizing epoch is invalid");
        rejectRows(connection, """
                SELECT id,source_epoch FROM ast_bucket_transfers WHERE source_epoch<1 LIMIT 1
                """, "Transfer source epoch is invalid");
        rejectRows(connection, """
                SELECT r.id,r.owner_epoch FROM ast_runs r JOIN ast_buckets b ON b.id=r.bucket_id
                WHERE r.owner_epoch>b.epoch LIMIT 1
                """, "Run authorizing epoch is ahead of its Bucket");
        rejectRows(connection, """
                SELECT a.id,a.authorizing_bucket_epoch FROM ast_task_attempts a
                JOIN ast_tasks t ON t.id=a.task_id JOIN ast_jobs j ON j.id=t.job_id
                JOIN ast_runs r ON r.id=j.run_id JOIN ast_buckets b ON b.id=r.bucket_id
                WHERE a.authorizing_bucket_epoch>b.epoch
                    OR a.authorizing_bucket_epoch>r.owner_epoch LIMIT 1
                """, "Attempt authorizing epoch is ahead of its Run or Bucket");
        verifySessionIds(connection, "SELECT id,instance_id FROM ast_brokers WHERE instance_id IS NOT NULL");
        verifySessionIds(connection, "SELECT id,owner_instance_id FROM ast_buckets WHERE owner_instance_id IS NOT NULL");
    }

    private void verifySessionIds(Connection connection, String query) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
            while (rows.next()) {
                String instance = rows.getString(2);
                try {
                    if (!UUID.fromString(instance).toString().equals(instance)) {
                        throw new IllegalArgumentException("noncanonical UUID");
                    }
                } catch (IllegalArgumentException invalid) {
                    throw rejected("Broker instance is invalid; id=" + rows.getString(1));
                }
            }
        }
    }

    private void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private void verifyTerminalExecutions(Connection connection) throws SQLException {
        rejectRows(connection, "SELECT id,status FROM ast_runs WHERE status NOT IN ('SUCCESS','FAILED') LIMIT 1",
                "Run is unfinished or UNKNOWN");
        rejectRows(connection, "SELECT id,status FROM ast_jobs WHERE status NOT IN ('SUCCESS','FAILED','BLOCKED') LIMIT 1",
                "Job is unfinished or UNKNOWN");
        rejectRows(connection, "SELECT id,status FROM ast_tasks WHERE status NOT IN ('SUCCESS','FAILED','DEAD') LIMIT 1",
                "Task is unfinished or UNKNOWN");
        // Check all history, including a noncurrent Attempt hidden by a terminal parent Task.
        rejectRows(connection, """
                SELECT id,status FROM ast_task_attempts
                WHERE status NOT IN ('SUCCESS','FAILED','TIMED_OUT','LOST') LIMIT 1
                """, "Attempt is unfinished or UNKNOWN");
    }

    private void verifyAssociations(Connection connection) throws SQLException {
        rejectRows(connection, """
                SELECT a.id,a.task_id FROM ast_task_attempts a LEFT JOIN ast_tasks t ON t.id=a.task_id
                WHERE t.id IS NULL LIMIT 1
                """, "Attempt has no parent Task");
        rejectRows(connection, """
                SELECT t.id,t.job_id FROM ast_tasks t LEFT JOIN ast_jobs j ON j.id=t.job_id
                WHERE j.id IS NULL LIMIT 1
                """, "Task has no parent Job");
        rejectRows(connection, """
                SELECT j.id,j.run_id FROM ast_jobs j LEFT JOIN ast_runs r ON r.id=j.run_id
                WHERE r.id IS NULL LIMIT 1
                """, "Job has no parent Run");
        rejectRows(connection, """
                SELECT r.id,r.trigger_id FROM ast_runs r LEFT JOIN ast_trigger_revisions revision
                    ON revision.trigger_id=r.trigger_id AND revision.revision=r.revision
                WHERE revision.trigger_id IS NULL LIMIT 1
                """, "Run has no published Trigger revision");
        rejectRows(connection, """
                SELECT r.id,r.workflow_id FROM ast_runs r LEFT JOIN ast_workflow_revisions revision
                    ON revision.workflow_id=r.workflow_id AND revision.revision=r.workflow_revision
                WHERE r.workflow_id IS NOT NULL AND revision.workflow_id IS NULL LIMIT 1
                """, "Run has no published Workflow revision");
    }

    private void verifyExecutionIdentities(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery("""
                SELECT t.id,t.execution_id,t.job_id,j.run_id FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id
                """)) {
            while (rows.next()) {
                String id = rows.getString("id");
                String executionId = rows.getString("execution_id");
                try {
                    if (executionId == null || !UUID.fromString(executionId).toString().equals(executionId)) {
                        throw new IllegalArgumentException("noncanonical UUID");
                    }
                } catch (IllegalArgumentException invalid) {
                    throw rejected("Task has an invalid executionId; id=" + id + ", value=" + executionId);
                }
                if (executionId.equals(id) || executionId.equals(rows.getString("job_id"))
                        || executionId.equals(rows.getString("run_id"))) {
                    throw rejected("Task executionId reuses an ordinary association ID; id=" + id);
                }
            }
        }
    }

    private void verifyCurrentAttempts(Connection connection) throws SQLException {
        rejectRows(connection, """
                SELECT t.id,t.current_attempt_no FROM ast_tasks t
                LEFT JOIN ast_task_attempts a ON a.task_id=t.id
                GROUP BY t.id,t.current_attempt_no
                HAVING t.current_attempt_no<>COALESCE(MAX(a.attempt_no),0)
                LIMIT 1
                """, "Task current Attempt does not match its latest recorded Attempt");
        rejectRows(connection, """
                SELECT t.id,t.current_attempt_no FROM ast_tasks t
                LEFT JOIN ast_task_attempts a ON a.task_id=t.id AND a.attempt_no=t.current_attempt_no
                WHERE t.current_attempt_no>0 AND a.id IS NULL LIMIT 1
                """, "Task current Attempt is missing");
        // Legacy terminal Tasks have currentNo=0; released retries may have cleared this mirror.
        rejectRows(connection, """
                SELECT t.id,t.worker_id FROM ast_tasks t JOIN ast_task_attempts a
                    ON a.task_id=t.id AND a.attempt_no=t.current_attempt_no
                WHERE t.worker_id IS NOT NULL AND t.worker_id<>a.worker_id LIMIT 1
                """, "Task Worker mirror disagrees with its current Attempt");
    }

    private void verifyTokens(Connection connection) throws SQLException {
        rejectRows(connection, """
                SELECT t.id,t.last_fencing_token FROM ast_tasks t
                LEFT JOIN ast_task_attempts a ON a.task_id=t.id AND a.attempt_no=t.current_attempt_no
                WHERE t.last_fencing_token <> CASE
                    WHEN a.id IS NULL THEN 0
                    WHEN a.status='LOST' AND a.fencing_token IS NOT NULL
                        THEN IF(a.fencing_token=9223372036854775807,a.fencing_token,a.fencing_token+1)
                    ELSE COALESCE(a.fencing_token,0) END
                LIMIT 1
                """, "Task fencing counter disagrees with its latest Attempt");
        rejectRows(connection, """
                SELECT id,fencing_token FROM ast_task_attempts
                WHERE (fencing_token IS NULL) <> (lease_expire_at_ms IS NULL)
                   OR fencing_token<=0 OR lease_expire_at_ms<=dispatched_at_ms OR lease_renew_seq<0
                LIMIT 1
                """, "Attempt has invalid lease facts");
        rejectRows(connection, """
                SELECT id,status FROM ast_task_attempts WHERE status='LOST' AND fencing_token IS NULL LIMIT 1
                """, "LOST Attempt lacks a fencing token");
        rejectRows(connection, """
                SELECT newer.id,newer.fencing_token FROM ast_task_attempts newer
                JOIN ast_task_attempts older ON older.task_id=newer.task_id
                    AND older.attempt_no<newer.attempt_no
                WHERE older.fencing_token IS NOT NULL
                    AND (newer.fencing_token IS NULL OR newer.fencing_token<=older.fencing_token)
                LIMIT 1
                """, "Attempt fencing tokens do not increase with Attempt number");
    }

    private void verifyBuckets(Connection connection) throws SQLException {
        rejectRows(connection, """
                SELECT id,status FROM ast_occurrences WHERE status='CLAIMED' LIMIT 1
                """, "Occurrence is claimed");
        rejectRows(connection, """
                SELECT o.id,o.schedule_id FROM ast_occurrences o LEFT JOIN ast_schedules s ON s.id=o.schedule_id
                WHERE s.id IS NULL OR (o.status='TRIGGERED' AND NOT EXISTS
                    (SELECT 1 FROM ast_runs r WHERE r.occurrence_id=o.id)) LIMIT 1
                """, "Occurrence association is incomplete");
        rejectRows(connection, """
                SELECT r.id,r.occurrence_id FROM ast_runs r LEFT JOIN ast_occurrences o ON o.id=r.occurrence_id
                WHERE r.occurrence_id IS NOT NULL AND (o.id IS NULL OR o.status<>'TRIGGERED'
                    OR r.trigger_id<>(SELECT s.trigger_id FROM ast_schedules s WHERE s.id=o.schedule_id)
                    OR r.revision<>(SELECT s.revision FROM ast_schedules s WHERE s.id=o.schedule_id)) LIMIT 1
                """, "Run occurrence association is inconsistent");
        rejectRows(connection, """
                SELECT s.id,s.trigger_id FROM ast_schedules s LEFT JOIN ast_trigger_revisions r
                  ON r.trigger_id=s.trigger_id AND r.revision=s.revision
                WHERE r.trigger_id IS NULL LIMIT 1
                """, "Schedule revision is missing");
        rejectRows(connection, "SELECT id,status FROM ast_bucket_transfers WHERE status NOT IN ('COMPLETED','CANCELLED','ABORTED_FAILOVER') LIMIT 1",
                "Bucket transfer is unfinished or invalid");
        rejectRows(connection, """
                SELECT t.id,t.bucket_id FROM ast_bucket_transfers t LEFT JOIN ast_buckets b ON b.id=t.bucket_id
                WHERE b.id IS NULL OR TRIM(t.source_broker_id)='' OR TRIM(t.target_broker_id)=''
                    OR t.source_broker_id=t.target_broker_id OR t.finished_at_ms IS NULL LIMIT 1
                """, "Bucket transfer history is invalid");
        rejectRows(connection, "SELECT id,state FROM ast_buckets WHERE state<>'ACTIVE' OR transfer_id IS NOT NULL OR TRIM(owner_broker_id)='' LIMIT 1",
                "Bucket has invalid ownership");
        int count;
        String initial;
        try (Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery("SELECT bucket_count,initial_brokers FROM ast_cluster_config WHERE id=1")) {
            if (!rows.next()) {
                throw rejected("Cluster configuration is missing");
            }
            count = rows.getInt(1);
            initial = rows.getString(2);
            if (count <= 0 || rows.next()) {
                throw rejected("Cluster configuration is invalid");
            }
        }
        rejectRows(connection, """
                SELECT id,initial_brokers FROM ast_cluster_config WHERE id<>1 OR bucket_count<=0
                  OR (initial_brokers IS NOT NULL AND (JSON_TYPE(initial_brokers)<>'ARRAY'
                      OR JSON_LENGTH(initial_brokers)=0)) LIMIT 1
                """, "Cluster configuration is invalid");
        try (Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery("SELECT COUNT(*),MIN(id),MAX(id) FROM ast_buckets")) {
            rows.next();
            long actual = rows.getLong(1);
            if ((initial == null && actual != 0) || (initial != null
                    && (actual != count || rows.getInt(2) != 0 || rows.getInt(3) != count - 1))) {
                throw rejected("Bucket map does not match configured count");
            }
        }
        rejectRows(connection, """
                SELECT c.id,j.broker_id FROM ast_cluster_config c,
                    JSON_TABLE(c.initial_brokers, '$[*]' COLUMNS (broker_id VARCHAR(128) PATH '$')) j
                WHERE j.broker_id IS NULL OR TRIM(j.broker_id)='' LIMIT 1
                """, "Initial Broker ID is invalid");
        rejectRows(connection, """
                SELECT MIN(c.id),j.broker_id FROM ast_cluster_config c,
                    JSON_TABLE(c.initial_brokers, '$[*]' COLUMNS (broker_id VARCHAR(128) PATH '$')) j
                GROUP BY j.broker_id HAVING COUNT(*)>1 LIMIT 1
                """, "Initial Broker IDs contain duplicates");
        verifyHash(connection, "SELECT id,id,bucket_id FROM ast_schedules", count);
        verifyHash(connection, "SELECT id,id,bucket_id FROM ast_occurrences", count);
        verifyHash(connection, """
                SELECT r.id,COALESCE(r.occurrence_id,r.trigger_id),r.bucket_id FROM ast_runs r
                """, count);
    }

    private void verifyHash(Connection connection, String sql, int count) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(sql)) {
            while (rows.next()) {
                if (rows.getInt(3) != BucketAssignment.bucketFor(rows.getString(2), count)) {
                    throw rejected("Incorrect bucket mapping; id=" + rows.getString(1));
                }
            }
        }
    }

    private void verifyBrokerLocks(Connection connection) throws Exception {
        String sql = """
                SELECT id FROM ast_brokers UNION SELECT owner_broker_id FROM ast_buckets
                UNION SELECT j.broker_id FROM ast_cluster_config c,
                    JSON_TABLE(c.initial_brokers, '$[*]' COLUMNS (broker_id VARCHAR(128) PATH '$')) j
                """;
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(sql);
                PreparedStatement lock = connection.prepareStatement("SELECT IS_USED_LOCK(?)")) {
            while (rows.next()) {
                String brokerId = rows.getString(1);
                if (brokerId == null || brokerId.isBlank() || !brokerId.equals(brokerId.strip()) || brokerId.length() > 128) {
                    throw rejected("Broker ID is invalid");
                }
                String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(brokerId.getBytes(StandardCharsets.UTF_8)));
                lock.setString(1, "asteria:broker:" + digest.substring(0, 48));
                try (ResultSet result = lock.executeQuery()) {
                    result.next();
                    result.getLong(1);
                    if (!result.wasNull()) {
                        throw rejected("Broker identity is active: " + brokerId);
                    }
                }
            }
        }
    }

    private void rejectRows(Connection connection, String query, String reason) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
            if (rows.next()) {
                throw rejected(reason + "; id=" + rows.getString(1) + ", value=" + rows.getString(2));
            }
        }
    }

    private IllegalStateException rejected(String reason) {
        return new IllegalStateException("P4-M3 upgrade rejected before DDL: " + reason);
    }
}
