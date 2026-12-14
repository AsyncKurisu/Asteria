package dev.asteria.storage;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WorkerCapacityMigrationIT {
    @Test
    void upgradePreservesDelayOccupancyAndAttemptHistory() {
        try (FailoverTestSchema schema = new FailoverTestSchema("21")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("worker-capacity-upgrade"));
            schema.terminalHistory();
            schema.jdbc.update("""
                    UPDATE ast_tasks SET status='DELAYED', delay_reason='CAPACITY_SNAPSHOT_UNAVAILABLE',
                        delay_count=27, next_dispatch_at_ms=200
                    """);
            schema.jdbc.update("""
                    UPDATE ast_buckets SET delayed_task_count=1
                    WHERE id=(SELECT bucket_id FROM ast_runs WHERE id='run')
                    """);
            var task = schema.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id='task'");
            var attempt = schema.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id='task'");
            schema.migrate("22");
            assertEquals(task, schema.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id='task'"));
            assertEquals(attempt, schema.jdbc.queryForMap("SELECT * FROM ast_task_attempts WHERE task_id='task'"));
            assertEquals(1L, schema.jdbc.queryForObject("SELECT SUM(delayed_task_count) FROM ast_buckets", Long.class));
            assertEquals(1, schema.jdbc.update("UPDATE ast_tasks SET delay_reason='WORKER_QUEUE_FULL'"));
        }
    }

    @Test
    void freshSchemaKeepsStateAndReasonConstraints() {
        try (FailoverTestSchema schema = new FailoverTestSchema("22")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("worker-capacity-fresh"));
            schema.terminalHistory();
            assertEquals(1, schema.jdbc.update(
                    "UPDATE ast_tasks SET status='DEAD', rejection_reason='CAPACITY_DELAY_LIMIT_EXHAUSTED'"));
            assertEquals(1, schema.jdbc.update(
                    "UPDATE ast_tasks SET rejection_reason='WORKER_QUEUE_FULL'"));
            assertThrows(DataAccessException.class, () -> schema.jdbc.update("UPDATE ast_tasks SET status='READY'"));
            assertThrows(DataAccessException.class,
                    () -> schema.jdbc.update("UPDATE ast_tasks SET delay_reason='WORKER_QUEUE_FULL'"));
            assertThrows(DataAccessException.class,
                    () -> schema.jdbc.update("UPDATE ast_tasks SET rejection_reason='MYSTERY'"));
        }
    }

    @Test
    void activeBrokerBlocksUpgradeBeforeConstraintsChange() {
        try (FailoverTestSchema schema = new FailoverTestSchema("21")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            buckets.initialize(64, List.of("worker-capacity-active"));
            schema.terminalHistory();
            try (BrokerSession session = buckets.openSession("worker-capacity-active", "http://active")) {
                assertThrows(RuntimeException.class, () -> schema.migrate("22"));
                assertTrue(session.isValid());
                assertThrows(DataAccessException.class, () -> schema.jdbc.update(
                        "UPDATE ast_tasks SET rejection_reason='WORKER_QUEUE_FULL'"));
            }
        }
    }
}
