package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

import java.sql.ResultSet;
import java.sql.Statement;

/** Extends the persisted capacity vocabulary while preserving existing Task and Attempt rows. */
public final class V22__worker_capacity_rejection extends BaseJavaMigration {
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
                    throw new IllegalStateException("P5-M5 upgrade requires stopped Brokers: " + active.getString(1));
                }
            }
            statement.execute("""
                    ALTER TABLE ast_tasks
                        DROP CHECK chk_task_delay_reason,
                        DROP CHECK chk_task_rejection_reason,
                        ADD CONSTRAINT chk_task_delay_reason_v22 CHECK (
                            delay_reason IS NULL OR (delay_count>0 AND delay_reason IN (
                                'TEMPORARILY_OVERLOADED','CAPACITY_SNAPSHOT_UNAVAILABLE',
                                'BROKER_DISPATCH_QUEUE_FULL','WORKER_QUEUE_FULL'))),
                        ADD CONSTRAINT chk_task_rejection_reason_v22 CHECK (
                            rejection_reason IS NULL OR (status='DEAD' AND rejection_reason IN (
                                'DELAYED_BACKLOG_FULL','CAPACITY_DELAY_LIMIT_EXHAUSTED','WORKER_QUEUE_FULL')))
                    """);
        }
    }
}
