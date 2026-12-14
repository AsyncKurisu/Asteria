package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

import java.sql.ResultSet;
import java.sql.Statement;

/** Adds dispatch deferral metadata to existing Tasks during a stopped upgrade. */
public class V20__task_dispatch_delay extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (Statement statement = context.getConnection().createStatement()) {
            try (ResultSet running = statement.executeQuery("""
                    SELECT id FROM (
                        SELECT id FROM ast_brokers UNION SELECT owner_broker_id FROM ast_buckets
                    ) brokers
                    WHERE IS_USED_LOCK(CONCAT('asteria:broker:',LEFT(SHA2(id,256),48))) IS NOT NULL
                    LIMIT 1
                    """)) {
                if (running.next()) {
                    throw new IllegalStateException("P5-M3 upgrade requires stopped Brokers: " + running.getString(1));
                }
            }
            try (ResultSet invalid = statement.executeQuery("SELECT id FROM ast_tasks WHERE status='DELAYED' LIMIT 1")) {
                if (invalid.next()) {
                    throw new IllegalStateException("Preexisting DELAYED Task lacks delay metadata: " + invalid.getString(1));
                }
            }
            statement.execute("""
                    ALTER TABLE ast_tasks
                        ADD COLUMN next_dispatch_at_ms BIGINT NULL,
                        ADD COLUMN delay_reason VARCHAR(48) NULL,
                        ADD COLUMN delay_count BIGINT NOT NULL DEFAULT 0,
                        ADD CONSTRAINT chk_task_delay_count CHECK (delay_count>=0),
                        ADD CONSTRAINT chk_task_delay_reason CHECK (delay_reason IS NULL OR (delay_count>0 AND
                            delay_reason IN ('TEMPORARILY_OVERLOADED','CAPACITY_SNAPSHOT_UNAVAILABLE',
                                'BROKER_DISPATCH_QUEUE_FULL'))),
                        ADD CONSTRAINT chk_task_delay_window CHECK (
                            (status='DELAYED' AND delay_reason IS NOT NULL AND next_dispatch_at_ms IS NOT NULL
                                AND (timeout_at_ms IS NULL OR next_dispatch_at_ms<=timeout_at_ms))
                            OR (status<>'DELAYED' AND next_dispatch_at_ms IS NULL)),
                        ADD INDEX idx_task_delay_due(status,next_dispatch_at_ms,id)
                    """);
        }
    }
}
