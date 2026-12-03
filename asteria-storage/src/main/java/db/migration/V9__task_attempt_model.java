package db.migration;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Adds logical execution identity and independent Attempt history after a stopped-cluster preflight. */
public class V9__task_attempt_model extends BaseJavaMigration {
    private static final int BACKFILL_BATCH_SIZE = 256;

    @Override
    public void migrate(Context context) throws Exception {
        Connection connection = context.getConnection();
        verifyTerminalExecutions(connection);
        verifyAssociations(connection);

        execute(connection, """
                ALTER TABLE ast_tasks
                    ADD COLUMN execution_id CHAR(36) NULL,
                    ADD COLUMN current_attempt_no INT NOT NULL DEFAULT 0,
                    ADD COLUMN updated_at_ms BIGINT NULL,
                    ADD COLUMN version BIGINT NOT NULL DEFAULT 0,
                    ADD CONSTRAINT chk_task_current_attempt_no CHECK (current_attempt_no >= 0),
                    ADD CONSTRAINT chk_task_version CHECK (version >= 0)
                """);
        backfillTasks(connection);
        execute(connection, """
                ALTER TABLE ast_tasks
                    MODIFY COLUMN execution_id CHAR(36) NOT NULL,
                    MODIFY COLUMN updated_at_ms BIGINT NOT NULL,
                    ADD CONSTRAINT uq_task_execution_id UNIQUE (execution_id)
                """);
        execute(connection, """
                CREATE TABLE ast_task_attempts (
                    id CHAR(36) NOT NULL PRIMARY KEY,
                    task_id CHAR(36) NOT NULL,
                    attempt_no INT NOT NULL,
                    worker_id VARCHAR(128) NOT NULL,
                    status VARCHAR(20) NOT NULL,
                    dispatched_at_ms BIGINT NOT NULL,
                    started_at_ms BIGINT NULL,
                    finished_at_ms BIGINT NULL,
                    error_code VARCHAR(64) NULL,
                    error_message TEXT NULL,
                    result JSON NULL,
                    error_stack_trace MEDIUMTEXT NULL,
                    cancel_requested_at_ms BIGINT NULL,
                    created_at_ms BIGINT NOT NULL,
                    updated_at_ms BIGINT NOT NULL,
                    CONSTRAINT uq_attempt_task_no UNIQUE (task_id, attempt_no),
                    CONSTRAINT fk_attempt_task FOREIGN KEY (task_id) REFERENCES ast_tasks(id),
                    CONSTRAINT chk_attempt_no CHECK (attempt_no > 0),
                    CONSTRAINT chk_attempt_status CHECK (status IN (
                        'DISPATCHING', 'DISPATCHED', 'RUNNING', 'CANCEL_REQUESTED',
                        'UNKNOWN', 'SUCCESS', 'FAILED', 'TIMED_OUT'
                    ))
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin
                """);
    }

    private void verifyTerminalExecutions(Connection connection) throws SQLException {
        rejectRows(connection, "SELECT id,status FROM ast_runs WHERE status NOT IN ('SUCCESS','FAILED') LIMIT 1",
                "Run is unfinished or UNKNOWN");
        rejectRows(connection, "SELECT id,status FROM ast_jobs WHERE status NOT IN ('SUCCESS','FAILED','BLOCKED') LIMIT 1",
                "Job is unfinished or UNKNOWN");
        rejectRows(connection, "SELECT id,status FROM ast_tasks WHERE status NOT IN ('SUCCESS','FAILED') LIMIT 1",
                "Task is unfinished or UNKNOWN");
    }

    private void verifyAssociations(Connection connection) throws SQLException {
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

    private void rejectRows(Connection connection, String query, String reason) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
            if (rows.next()) {
                throw new IllegalStateException("P2-M1 upgrade rejected before DDL: " + reason
                        + "; id=" + rows.getString(1) + ", value=" + rows.getString(2));
            }
        }
    }

    private void backfillTasks(Connection connection) throws SQLException {
        String cursor = null;
        while (true) {
            List<String> ids = readTaskPage(connection, cursor);
            if (ids.isEmpty()) {
                return;
            }
            try (PreparedStatement update = connection.prepareStatement("""
                    UPDATE ast_tasks SET execution_id=?,
                        updated_at_ms=COALESCE(finished_at_ms,started_at_ms,created_at_ms)
                    WHERE id=?
                    """)) {
                for (String id : ids) {
                    update.setString(1, UUID.randomUUID().toString());
                    update.setString(2, id);
                    update.addBatch();
                }
                update.executeBatch();
            }
            cursor = ids.get(ids.size() - 1);
        }
    }

    private List<String> readTaskPage(Connection connection, String cursor) throws SQLException {
        String query = cursor == null
                ? "SELECT id FROM ast_tasks ORDER BY id LIMIT ?"
                : "SELECT id FROM ast_tasks WHERE id>? ORDER BY id LIMIT ?";
        List<String> ids = new ArrayList<>(BACKFILL_BATCH_SIZE);
        try (PreparedStatement select = connection.prepareStatement(query)) {
            int parameter = 1;
            if (cursor != null) {
                select.setString(parameter++, cursor);
            }
            select.setInt(parameter, BACKFILL_BATCH_SIZE);
            try (ResultSet rows = select.executeQuery()) {
                while (rows.next()) {
                    ids.add(rows.getString(1));
                }
            }
        }
        return ids;
    }

    private void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
