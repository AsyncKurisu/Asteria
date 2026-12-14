package dev.asteria.storage;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DelayedBacklogMigrationIT {
    @Test
    void upgradeCountsExistingDelaysWithoutChangingExecutionHistory() {
        try (FailoverTestSchema schema = new FailoverTestSchema("20")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            schema.terminalHistory();
            schema.jdbc.update("UPDATE ast_runs SET status='RUNNING',finished_at_ms=NULL");
            schema.jdbc.update("UPDATE ast_jobs SET status='RETRY_WAIT'");
            schema.jdbc.update("""
                    UPDATE ast_tasks SET status='DELAYED',finished_at_ms=NULL,delay_count=3,
                        delay_reason='TEMPORARILY_OVERLOADED',next_dispatch_at_ms=200,next_retry_at_ms=100
                    """);
            schema.jdbc.update("""
                    INSERT INTO ast_tasks(id,job_id,execution_id,status,created_at_ms,updated_at_ms,
                        delay_count,delay_reason,next_dispatch_at_ms)
                    VALUES('other','job','other-execution','DELAYED',1,1,1,'TEMPORARILY_OVERLOADED',200)
                    """);
            var previousTask = schema.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id='task'");
            var previousAttempt = schema.jdbc.queryForMap("SELECT * FROM ast_task_attempts");
            schema.migrate("21");
            var upgradedTask = schema.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id='task'");
            assertTrue(upgradedTask.containsKey("rejection_reason"));
            assertNull(upgradedTask.remove("rejection_reason"));
            assertEquals(previousTask, upgradedTask);
            assertEquals(previousAttempt, schema.jdbc.queryForMap("SELECT * FROM ast_task_attempts"));
            assertEquals(2, schema.jdbc.queryForObject("SELECT SUM(delayed_task_count) FROM ast_buckets", Integer.class));
            assertEquals(2, schema.jdbc.queryForObject("""
                    SELECT b.delayed_task_count FROM ast_runs r JOIN ast_buckets b ON b.id=r.bucket_id
                    """, Integer.class));
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            try (BrokerSession session = buckets.openSession("a", "http://a")) {
                assertThrows(IllegalStateException.class,
                        () -> buckets.initializeForSession(64, List.of("a"), session, 64));
                assertNull(schema.jdbc.queryForObject(
                        "SELECT max_delayed_tasks FROM ast_cluster_config WHERE id=1", Integer.class));
                assertDoesNotThrow(() -> buckets.initializeForSession(64, List.of("a"), session, 128));
                assertThrows(IllegalStateException.class,
                        () -> buckets.initializeForSession(64, List.of("a"), session, 129));
                assertEquals(128, schema.jdbc.queryForObject(
                        "SELECT max_delayed_tasks FROM ast_cluster_config WHERE id=1", Integer.class));
            }
        }
    }

    @Test
    void freshSchemaRequiresStoppedUpgradeAndInitializesEmptyCounters() {
        try (FailoverTestSchema schema = new FailoverTestSchema("21")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            assertEquals(64, schema.jdbc.queryForObject(
                    "SELECT COUNT(*) FROM ast_buckets WHERE delayed_task_count=0", Integer.class));
            assertNull(schema.jdbc.queryForObject(
                    "SELECT max_delayed_tasks FROM ast_cluster_config WHERE id=1", Integer.class));
            assertThrows(org.springframework.dao.DataAccessException.class,
                    () -> schema.jdbc.update("UPDATE ast_buckets SET delayed_task_count=-1 WHERE id=0"));
        }
        try (FailoverTestSchema schema = new FailoverTestSchema("20")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            try (BrokerIdentityLock identity = new BrokerIdentityLock(schema.source, "a")) {
                assertThrows(RuntimeException.class, () -> schema.migrate("21"));
                assertTrue(identity.isValid());
                assertEquals(0, schema.jdbc.queryForObject("""
                        SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE()
                            AND table_name='ast_buckets' AND column_name='delayed_task_count'
                        """, Integer.class));
            }
        }
    }
}
