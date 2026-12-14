package dev.asteria.storage;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.*;

class JdbcTaskQueryStoreIT {
    @Test
    void combinesTriggerTimeAndLiteralErrorFiltersWithStableCursorPagination() {
        try (TestSchema schema = new TestSchema()) {
            String a = schema.task(1, "one", 100, "failed %_!\\ literal", "DEAD");
            String b = schema.task(2, "one", 100, "failed %_!\\ literal", "DEAD");
            schema.task(3, "one", 99, "failed %_!\\ literal", "DEAD");
            schema.task(4, "one", 101, "failed %_!\\ literal", "DEAD");
            schema.task(5, "two", 100, "failed %_!\\ literal", "DEAD");
            schema.task(6, "one", 100, "failed XX literal", "DEAD");
            schema.task(7, "one", 100, "failed %_!\\ literal", "SUCCESS");

            DeadTaskPage first = schema.queries.dead("one", Instant.ofEpochMilli(100),
                    Instant.ofEpochMilli(101), "%_!\\", null, 1);
            assertEquals(List.of(b), first.getItems().stream().map(row -> row.getTask().getId()).toList());
            assertNotNull(first.getNextCursor());
            assertEquals("one", first.getItems().get(0).getTriggerId());
            assertEquals("run-one", first.getItems().get(0).getRunId());
            assertEquals(Instant.ofEpochMilli(100), first.getItems().get(0).getTask().getDeadAt());

            DeadTaskPage second = schema.queries.dead("one", Instant.ofEpochMilli(100),
                    Instant.ofEpochMilli(101), "%_!\\", first.getNextCursor(), 1);
            assertEquals(List.of(a), second.getItems().stream().map(row -> row.getTask().getId()).toList());
            assertNull(second.getNextCursor());
            assertThrows(IllegalArgumentException.class, () -> schema.queries.dead(null, null, null, null,
                    first.getNextCursor() + "=", 50));
        }
    }

    @Test
    void readsLatestHumanAuditAndPagedAttemptHistoryWithoutChangingFacts() {
        try (TestSchema schema = new TestSchema()) {
            String task = schema.task(1, "one", 100, "last failure", "DEAD");
            for (int number = 1; number <= 3; number++) {
                schema.jdbc.update("""
                        INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,
                            dispatched_at_ms,started_at_ms,finished_at_ms,error_message,created_at_ms,updated_at_ms)
                        VALUES (?,?,?,'worker','FAILED',1,2,3,?,1,3)
                        """, UUID.randomUUID().toString(), task, number, "error-" + number);
            }
            for (int version : List.of(2, 4)) {
                schema.jdbc.update("""
                        INSERT INTO ast_task_manual_retries(id,task_id,requested_at_ms,broker_id,previous_broker_id,
                            reason,`operator`,source_version,previous_attempt_no,previous_dead_at_ms,
                            previous_error_message,previous_timeout_at_ms,timeout_at_ms,attempt_no)
                        VALUES (?,?,10,'broker-b','broker-a',?,'caller-label',?,2,9,'old failure',20,30,3)
                        """, UUID.randomUUID().toString(), task, "reason-" + version, version);
            }
            TaskDetails detail = schema.queries.detail(task);
            assertEquals("reason-4", detail.getLatestManualRetry().getReason());
            assertEquals("caller-label", detail.getLatestManualRetry().getOperator());
            assertEquals("broker-a", detail.getLatestManualRetry().getPreviousBrokerId());
            assertEquals("broker-b", detail.getLatestManualRetry().getBrokerId());
            assertEquals(3, detail.getLatestManualRetry().getAttemptNo());
            assertEquals("last failure", detail.getTask().getErrorMessage());
            AttemptPage first = schema.queries.attempts(task, 0, 2);
            assertEquals(List.of(1, 2), first.getItems().stream().map(TaskAttempt::getAttemptNo).toList());
            assertEquals(2, first.getNextAttemptNo());
            AttemptPage second = schema.queries.attempts(task, first.getNextAttemptNo(), 2);
            assertEquals(List.of(3), second.getItems().stream().map(TaskAttempt::getAttemptNo).toList());
            assertNull(second.getNextAttemptNo());
            assertEquals("error-3", second.getItems().get(0).getErrorMessage());
            assertEquals(3, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts", Integer.class));
        }
    }

    @Test
    void missingTaskIsNotAnEmptyAttemptHistoryAndLegacyHistoryCanBeEmpty() {
        try (TestSchema schema = new TestSchema()) {
            assertThrows(NoSuchElementException.class, () -> schema.queries.detail("missing"));
            assertThrows(NoSuchElementException.class, () -> schema.queries.attempts("missing", 0, 50));
            String task = schema.task(1, "one", 100, "legacy", "DEAD");
            assertTrue(schema.queries.attempts(task, 0, 50).getItems().isEmpty());
            assertNull(schema.queries.detail(task).getLatestManualRetry());
        }
    }

    @Test
    void taskDetailExposesPersistedDelayWithoutAnAttempt() {
        try (TestSchema schema = new TestSchema()) {
            String id = schema.task(1, "one", 100, null, "READY");
            schema.jdbc.update("UPDATE ast_runs SET status='READY' WHERE id='run-one'");
            schema.jdbc.update("UPDATE ast_jobs SET status='READY' WHERE id='job-one'");
            schema.jdbc.update("UPDATE ast_tasks SET status='DELAYED',next_dispatch_at_ms=200,dead_at_ms=NULL,"
                    + "delay_reason='CAPACITY_SNAPSHOT_UNAVAILABLE',delay_count=1 WHERE id=?", id);
            TaskData task = schema.queries.detail(id).getTask();
            assertEquals("DELAYED", task.getStatus());
            assertEquals(Instant.ofEpochMilli(200), task.getNextDispatchAt());
            assertEquals(DelayReason.CAPACITY_SNAPSHOT_UNAVAILABLE, task.getDelayReason());
            assertEquals(1, task.getDelayCount());
            assertEquals(0, task.getCurrentAttemptNo());
            assertTrue(schema.queries.attempts(id, 0, 50).getItems().isEmpty());
        }
    }

    private static final class TestSchema implements AutoCloseable {
        private final String name = "p2m5_query_" + UUID.randomUUID().toString().replace("-", "");
        private final JdbcTemplate admin;
        private final JdbcTemplate jdbc;
        private final JdbcTaskQueryStore queries;

        private TestSchema() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url, "Integration requires a dedicated ASTERIA_TEST_MYSQL_URL");
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
            int question = url.indexOf('?');
            String suffix = question < 0 ? "" : url.substring(question);
            String base = question < 0 ? url : url.substring(0, question);
            var source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + name + suffix,
                    user, password);
            try {
                Flyway.configure().dataSource(source).load().migrate();
                jdbc = new JdbcTemplate(source);
                queries = new JdbcTaskQueryStore(source);
            } catch (RuntimeException failure) {
                admin.execute("DROP DATABASE " + name);
                throw failure;
            }
        }

        private String task(int number, String trigger, long deadAt, String error, String status) {
            if (jdbc.queryForObject("SELECT COUNT(*) FROM ast_triggers WHERE id=?", Integer.class, trigger) == 0) {
                jdbc.update("INSERT INTO ast_triggers(id,name,created_at_ms,updated_at_ms) VALUES(?,?,1,1)", trigger, trigger);
                jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) "
                        + "VALUES(?,1,'{}',1)", trigger);
                jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,bucket_id) "
                        + "VALUES(?,?,1,'FAILED',1,0)", "run-" + trigger, trigger);
                jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES(?,?,'FAILED')", "job-" + trigger, "run-" + trigger);
            }
            String id = String.format("00000000-0000-0000-0000-%012d", number);
            jdbc.update("""
                    INSERT INTO ast_tasks(id,job_id,execution_id,status,created_at_ms,updated_at_ms,dead_at_ms,error_message)
                    VALUES(?,?,?,?,1,1,?,?)
                    """, id, "job-" + trigger, UUID.randomUUID().toString(), status, deadAt, error);
            return id;
        }

        @Override
        public void close() {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
