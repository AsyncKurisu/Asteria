package db.migration;

import dev.asteria.storage.BucketAssignment;
import java.sql.*;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Stop-the-world upgrade: reject all uncertain or unfinished execution before DDL. */
public class V8__bucket_ownership extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        Connection connection = context.getConnection();
        int count = Integer.parseInt(context.getConfiguration().getPlaceholders().getOrDefault("bucketCount", "64"));
        if (count <= 0) {
            throw new IllegalArgumentException("bucketCount must be positive");
        }
        for (String query : new String[] {
                "SELECT COUNT(*) FROM ast_runs WHERE status NOT IN ('SUCCESS','FAILED')",
                "SELECT COUNT(*) FROM ast_jobs WHERE status NOT IN ('SUCCESS','FAILED','BLOCKED')",
                "SELECT COUNT(*) FROM ast_tasks WHERE status NOT IN ('SUCCESS','FAILED')"}) {
            try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(query)) {
                rows.next();
                if (rows.getLong(1) != 0) {
                    throw new IllegalStateException("M10 upgrade requires all existing execution to be terminal; UNKNOWN cannot migrate");
                }
            }
        }
        execute(connection, "CREATE TABLE ast_cluster_config (id INT NOT NULL PRIMARY KEY, bucket_count INT NOT NULL, initial_brokers JSON NULL)" + suffix());
        execute(connection, "INSERT INTO ast_cluster_config(id,bucket_count,initial_brokers) VALUES(1," + count + ",NULL)");
        execute(connection, "CREATE TABLE ast_brokers (id VARCHAR(128) NOT NULL PRIMARY KEY,http_address VARCHAR(1024) NOT NULL,status VARCHAR(20) NOT NULL,heartbeat_at_ms BIGINT NOT NULL)" + suffix());
        execute(connection, "CREATE TABLE ast_buckets (id INT NOT NULL PRIMARY KEY,owner_broker_id VARCHAR(128) NOT NULL,state VARCHAR(20) NOT NULL,transfer_id CHAR(36) NULL)" + suffix());
        execute(connection, "CREATE TABLE ast_bucket_transfers (id CHAR(36) NOT NULL PRIMARY KEY,bucket_id INT NOT NULL,source_broker_id VARCHAR(128) NOT NULL,target_broker_id VARCHAR(128) NOT NULL,status VARCHAR(20) NOT NULL,blocked_reason VARCHAR(255) NULL,created_at_ms BIGINT NOT NULL,finished_at_ms BIGINT NULL,INDEX idx_transfer_source(source_broker_id,status),FOREIGN KEY(bucket_id) REFERENCES ast_buckets(id))" + suffix());
        execute(connection, "ALTER TABLE ast_schedules ADD COLUMN bucket_id INT NULL");
        execute(connection, "ALTER TABLE ast_occurrences ADD COLUMN bucket_id INT NULL");
        execute(connection, "ALTER TABLE ast_runs ADD COLUMN bucket_id INT NULL,ADD COLUMN broker_id VARCHAR(128) NULL");
        backfill(connection, "ast_schedules", "id", count);
        backfill(connection, "ast_occurrences", "id", count);
        backfill(connection, "ast_runs", "trigger_id", count);
        execute(connection, "UPDATE ast_runs r JOIN ast_occurrences o ON o.id=r.occurrence_id SET r.bucket_id=o.bucket_id");
        execute(connection, "ALTER TABLE ast_schedules MODIFY bucket_id INT NOT NULL,ADD INDEX idx_schedule_bucket(bucket_id,enabled,next_fire_time_ms)");
        execute(connection, "ALTER TABLE ast_occurrences MODIFY bucket_id INT NOT NULL,ADD INDEX idx_occurrence_bucket(bucket_id,status,fire_time_ms)");
        execute(connection, "ALTER TABLE ast_runs MODIFY bucket_id INT NOT NULL,ADD INDEX idx_run_bucket(bucket_id,status)");
    }

    private void backfill(Connection connection, String table, String source, int count) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery("SELECT id," + source + " AS resource_id FROM " + table);
                PreparedStatement update = connection.prepareStatement("UPDATE " + table + " SET bucket_id=? WHERE id=?")) {
            while (rows.next()) {
                update.setInt(1, BucketAssignment.bucketFor(rows.getString("resource_id"), count));
                update.setString(2, rows.getString("id"));
                update.addBatch();
            }
            update.executeBatch();
        }
    }

    private void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private String suffix() {
        return " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin";
    }
}
