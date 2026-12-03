package db.migration;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Adds logical DEAD management and an audit trail after validating a stopped execution chain. */
public class V11__dead_task_manual_retry extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        // V10 is a read-only contract check. Repeat its exact validation before any MySQL DDL,
        // including checks of noncurrent Attempt history, identity and published associations.
        try {
            new V10__execution_state_contract().migrate(context);
        } catch (IllegalStateException rejected) {
            throw new IllegalStateException("P2-M5 upgrade rejected before DDL: " + rejected.getMessage(), rejected);
        }
        Connection connection = context.getConnection();
        execute(connection, """
                ALTER TABLE ast_tasks
                    ADD COLUMN dead_at_ms BIGINT NULL,
                    ADD INDEX idx_task_dead_query (status, dead_at_ms, id)
                """);
        execute(connection, """
                ALTER TABLE ast_runs
                    ADD COLUMN schedule_feedback_consumed BOOLEAN NOT NULL DEFAULT FALSE
                """);
        execute(connection, """
                CREATE TABLE ast_task_manual_retries (
                    id CHAR(36) NOT NULL PRIMARY KEY,
                    task_id CHAR(36) NOT NULL,
                    requested_at_ms BIGINT NOT NULL,
                    broker_id VARCHAR(128) NOT NULL,
                    previous_broker_id VARCHAR(128) NULL,
                    reason VARCHAR(1024) NOT NULL,
                    `operator` VARCHAR(128) NULL,
                    source_version BIGINT NOT NULL,
                    previous_attempt_no INT NOT NULL,
                    previous_dead_at_ms BIGINT NOT NULL,
                    previous_error_message TEXT NULL,
                    previous_timeout_at_ms BIGINT NULL,
                    timeout_at_ms BIGINT NULL,
                    attempt_no INT NULL,
                    CONSTRAINT uq_manual_retry_source UNIQUE (task_id, source_version),
                    CONSTRAINT fk_manual_retry_task FOREIGN KEY (task_id) REFERENCES ast_tasks(id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin
                """);
        // This is the observed time of migration into DEAD, not an invented historical failure time.
        try (PreparedStatement update = connection.prepareStatement(
                "UPDATE ast_tasks SET status='DEAD',dead_at_ms=? WHERE status='FAILED'")) {
            update.setLong(1, System.currentTimeMillis());
            update.executeUpdate();
        }
        // Historical completion is already settled. Consumed does not prove a past feedback call;
        // it prevents a later manual reopening from changing the original scheduling timeline.
        execute(connection, "UPDATE ast_runs SET schedule_feedback_consumed=TRUE WHERE status IN ('SUCCESS','FAILED')");
    }

    private void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
