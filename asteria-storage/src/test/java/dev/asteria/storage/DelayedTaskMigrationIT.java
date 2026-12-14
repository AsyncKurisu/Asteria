package dev.asteria.storage;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;

import java.sql.SQLException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DelayedTaskMigrationIT {
    @Test
    void freshInstallIndexesDueTasksAndRejectsInvalidDelayFacts() {
        try (FailoverTestSchema schema = new FailoverTestSchema("20")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            schema.terminalHistory();
            assertEquals("status,next_dispatch_at_ms,id", schema.jdbc.queryForObject("""
                    SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                    FROM information_schema.statistics WHERE table_schema=DATABASE()
                    AND table_name='ast_tasks' AND index_name='idx_task_delay_due'
                    """, String.class));
            var explain = schema.jdbc.queryForMap("""
                    EXPLAIN SELECT id FROM ast_tasks WHERE status='DELAYED' AND next_dispatch_at_ms<=100
                    ORDER BY next_dispatch_at_ms,id LIMIT 64
                    """);
            assertTrue(String.valueOf(explain.get("possible_keys")).contains("idx_task_delay_due"), explain.toString());

            assertCheck(schema, "chk_task_delay_window", "UPDATE ast_tasks SET status='DELAYED' WHERE id='task'");
            assertCheck(schema, "chk_task_delay_window", "UPDATE ast_tasks SET next_dispatch_at_ms=100 WHERE id='task'");
            assertCheck(schema, "chk_task_delay_count", "UPDATE ast_tasks SET delay_count=-1 WHERE id='task'");
            assertCheck(schema, "chk_task_delay_reason", """
                    UPDATE ast_tasks SET status='DELAYED',next_dispatch_at_ms=100,delay_count=1,delay_reason='OTHER'
                    WHERE id='task'
                    """);
        }
    }

    private static void assertCheck(FailoverTestSchema schema, String constraint, String sql) {
        DataAccessException failure = assertThrows(DataAccessException.class, () -> schema.jdbc.update(sql));
        SQLException mysql = assertInstanceOf(SQLException.class, failure.getMostSpecificCause());
        assertEquals(3819, mysql.getErrorCode(), mysql.getMessage());
        assertTrue(mysql.getMessage().contains(constraint), mysql.getMessage());
    }

    @Test
    void stoppedUpgradeRetainsActiveTasksAndTheirOwnershipAndAttemptHistory() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
            schema.terminalHistory();
            schema.jdbc.update("UPDATE ast_runs SET status='RUNNING',finished_at_ms=NULL");
            schema.jdbc.update("UPDATE ast_jobs SET status='RUNNING'");
            schema.jdbc.update("UPDATE ast_tasks SET status='RUNNING',finished_at_ms=NULL,last_fencing_token=7");
            schema.jdbc.update("UPDATE ast_task_attempts SET status='RUNNING',finished_at_ms=NULL");
            var originalTask = schema.jdbc.queryForMap("SELECT * FROM ast_tasks");
            var originalRun = schema.jdbc.queryForMap("SELECT * FROM ast_runs");
            var originalAttempt = schema.jdbc.queryForMap("SELECT * FROM ast_task_attempts");
            var originalBucket = schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id");

            schema.migrate("20");

            var upgraded = schema.jdbc.queryForMap("SELECT * FROM ast_tasks");
            assertTrue(upgraded.containsKey("next_dispatch_at_ms"));
            assertNull(upgraded.remove("next_dispatch_at_ms"));
            assertTrue(upgraded.containsKey("delay_reason"));
            assertNull(upgraded.remove("delay_reason"));
            assertEquals(0L, upgraded.remove("delay_count"));
            assertEquals(originalTask, upgraded);
            assertEquals(originalRun, schema.jdbc.queryForMap("SELECT * FROM ast_runs"));
            assertEquals(originalAttempt, schema.jdbc.queryForMap("SELECT * FROM ast_task_attempts"));
            assertEquals(originalBucket, schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
        }
    }

    @Test
    void liveBrokerBlocksUpgradeBeforeAddingColumns() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            try (BrokerIdentityLock identity = new BrokerIdentityLock(schema.source, "a")) {
                assertThrows(RuntimeException.class, () -> schema.migrate("20"));
                assertEquals(0, schema.jdbc.queryForObject("""
                        SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE()
                        AND table_name='ast_tasks' AND column_name='next_dispatch_at_ms'
                        """, Integer.class));
                assertTrue(identity.isValid());
            }
        }
    }
}
