package db.migration;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Adds lease metadata after validating the stopped Phase 2 execution chain.
 *
 * <p>The upgrade guard deliberately uses V11 terminal semantics, including DEAD Tasks.
 * It runs before MySQL DDL, which cannot be rolled back transactionally.
 */
public class V12__attempt_lease_model extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        Connection connection = context.getConnection();
        verifyTerminalExecutions(connection);
        verifyAssociations(connection);
        verifyExecutionIdentities(connection);
        verifyCurrentAttempts(connection);
        execute(connection, """
                ALTER TABLE ast_tasks
                    ADD COLUMN last_fencing_token BIGINT NOT NULL DEFAULT 0,
                    ADD CONSTRAINT chk_task_last_fencing_token CHECK (last_fencing_token >= 0)
                """);
        execute(connection, """
                ALTER TABLE ast_task_attempts
                    ADD COLUMN fencing_token BIGINT NULL,
                    ADD COLUMN lease_expire_at_ms BIGINT NULL,
                    ADD CONSTRAINT chk_attempt_positive_fencing_token
                        CHECK (fencing_token IS NULL OR fencing_token > 0),
                    ADD CONSTRAINT chk_attempt_lease_pair
                        CHECK ((fencing_token IS NULL AND lease_expire_at_ms IS NULL)
                            OR (fencing_token IS NOT NULL AND lease_expire_at_ms IS NOT NULL)),
                    ADD CONSTRAINT chk_attempt_lease_expiry
                        CHECK (lease_expire_at_ms IS NULL OR lease_expire_at_ms > dispatched_at_ms),
                    ADD CONSTRAINT uq_attempt_task_fencing_token UNIQUE (task_id, fencing_token)
                """);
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
                WHERE status NOT IN ('SUCCESS','FAILED','TIMED_OUT') LIMIT 1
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

    private void rejectRows(Connection connection, String query, String reason) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
            if (rows.next()) {
                throw rejected(reason + "; id=" + rows.getString(1) + ", value=" + rows.getString(2));
            }
        }
    }

    private IllegalStateException rejected(String reason) {
        return new IllegalStateException("P3-M1 upgrade rejected before DDL: " + reason);
    }
}
