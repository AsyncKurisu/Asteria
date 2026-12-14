package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

import java.sql.ResultSet;
import java.sql.Statement;

/** Adds transactional per-Bucket occupancy to an existing stopped cluster. */
public final class V21__delayed_backlog_limit extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (Statement statement = context.getConnection().createStatement()) {
            try (ResultSet active = statement.executeQuery("""
                    SELECT id FROM (
                        SELECT id FROM ast_brokers UNION SELECT owner_broker_id FROM ast_buckets
                    ) brokers
                    WHERE IS_USED_LOCK(CONCAT('asteria:broker:',LEFT(SHA2(id,256),48))) IS NOT NULL
                    LIMIT 1
                    """)) {
                if (active.next()) {
                    throw new IllegalStateException("P5-M4 upgrade requires stopped Brokers: " + active.getString(1));
                }
            }
            try (ResultSet invalid = statement.executeQuery("""
                    SELECT t.id FROM ast_tasks t
                    LEFT JOIN ast_jobs j ON j.id=t.job_id
                    LEFT JOIN ast_runs r ON r.id=j.run_id
                    LEFT JOIN ast_buckets b ON b.id=r.bucket_id
                    WHERE t.status='DELAYED' AND b.id IS NULL LIMIT 1
                    """)) {
                if (invalid.next()) {
                    throw new IllegalStateException("DELAYED Task lacks a valid Run Bucket: " + invalid.getString(1));
                }
            }
            statement.execute("""
                    ALTER TABLE ast_cluster_config ADD COLUMN max_delayed_tasks INT NULL,
                        ADD CONSTRAINT chk_cluster_delayed_limit CHECK (max_delayed_tasks >= bucket_count)
                    """);
            statement.execute("""
                    ALTER TABLE ast_buckets ADD COLUMN delayed_task_count BIGINT NOT NULL DEFAULT 0,
                        ADD CONSTRAINT chk_bucket_delayed_count CHECK (delayed_task_count >= 0)
                    """);
            statement.execute("""
                    ALTER TABLE ast_tasks ADD COLUMN rejection_reason VARCHAR(48) NULL,
                        ADD CONSTRAINT chk_task_rejection_reason CHECK (rejection_reason IS NULL OR
                            (status='DEAD' AND rejection_reason='DELAYED_BACKLOG_FULL'))
                    """);
            statement.execute("""
                    UPDATE ast_buckets b JOIN (
                        SELECT r.bucket_id,COUNT(*) AS occupied FROM ast_tasks t
                        JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id
                        WHERE t.status='DELAYED' GROUP BY r.bucket_id
                    ) delays ON delays.bucket_id=b.id
                    SET b.delayed_task_count=delays.occupied
                    """);
        }
    }
}
