package dev.asteria.storage;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.*;

class TaskAttemptMigrationIT {
    @Test
    void freshInstallCreatesAttemptSchemaAndRepeatedMigrationIsANoop() {
        try (TestSchema schema = new TestSchema()) {
            schema.latest().migrate();
            assertEquals(4, schema.number("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? "
                    + "AND table_name='ast_tasks' AND column_name IN "
                    + "('execution_id','current_attempt_no','updated_at_ms','version')", schema.name));
            assertEquals(1, schema.number("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? "
                    + "AND table_name='ast_task_attempts' AND engine='InnoDB' AND table_collation='utf8mb4_0900_bin'", schema.name));
            assertEquals(0, schema.number("SELECT COUNT(*) FROM ast_task_attempts"));
            assertEquals(0, schema.latest().migrate().migrationsExecuted);
        }
    }

    @Test
    void upgradesTerminalHistoryWithoutInventingAttemptsOrChangingAssociations() {
        try (TestSchema schema = new TestSchema()) {
            schema.v8();
            schema.history();
            schema.jdbc.update("INSERT INTO ast_workflows(id,name,created_at_ms,updated_at_ms) VALUES('workflow','dag',1,1)");
            schema.jdbc.update("INSERT INTO ast_workflow_revisions(workflow_id,revision,configuration,published_at_ms) "
                    + "VALUES('workflow',1,'{}',1)");
            schema.jdbc.update("UPDATE ast_runs SET workflow_id='workflow',workflow_revision=1");
            schema.jdbc.update("UPDATE ast_jobs SET node_key='node',node_type='EXECUTOR',configuration='{\"mode\":\"ordinary\"}'");
            schema.jdbc.update("INSERT INTO ast_jobs(id,run_id,status,node_key,node_type) VALUES('blocked','run','BLOCKED','blocked','END')");
            schema.jdbc.update("UPDATE ast_tasks SET retry_count=3,worker_id='worker-a',target_worker_id='worker-a',"
                    + "result='{\"value\":42}',error_message='historical-error',error_stack_trace='stack',"
                    + "started_at_ms=20,finished_at_ms=30,next_retry_at_ms=40,timeout_at_ms=50,cancel_requested_at_ms=25");
            schema.jdbc.update("INSERT INTO ast_tasks(id,job_id,status,worker_id,target_worker_id,created_at_ms,started_at_ms) "
                    + "VALUES('task-b','job','FAILED','worker-b','worker-b',11,21)");
            schema.jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms) VALUES('task-c','job','SUCCESS',12)");
            // More than one backfill page; retry_count does not imply reconstructable Attempt history.
            List<Object[]> rows = new ArrayList<>();
            for (int index = 0; index < 517; index++) {
                rows.add(new Object[] {String.format("history-%04d", index), "job", "SUCCESS", 100L});
            }
            schema.jdbc.batchUpdate("INSERT INTO ast_tasks(id,job_id,status,created_at_ms) VALUES(?,?,?,?)", rows);
            Map<String, Object> originalTask = schema.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id='task'");
            List<Map<String, Object>> originalRuns = schema.jdbc.queryForList("SELECT * FROM ast_runs ORDER BY id");
            List<Map<String, Object>> originalJobs = schema.jdbc.queryForList("SELECT * FROM ast_jobs ORDER BY id");
            List<Map<String, Object>> originalOccurrences = schema.jdbc.queryForList("SELECT * FROM ast_occurrences");
            List<Map<String, Object>> originalBuckets = schema.jdbc.queryForList("SELECT * FROM ast_buckets");

            schema.latest().migrate();

            Map<String, Object> migrated = schema.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id='task'");
            originalTask.forEach((column, value) -> assertEquals(value, migrated.get(column), column));
            assertEquals(originalRuns, schema.jdbc.queryForList("SELECT * FROM ast_runs ORDER BY id"));
            assertEquals(originalJobs, schema.jdbc.queryForList("SELECT * FROM ast_jobs ORDER BY id"));
            assertEquals(originalOccurrences, schema.jdbc.queryForList("SELECT * FROM ast_occurrences"));
            assertEquals(originalBuckets, schema.jdbc.queryForList("SELECT * FROM ast_buckets"));
            assertEquals(520, schema.number("SELECT COUNT(DISTINCT execution_id) FROM ast_tasks"));
            assertEquals(0, schema.number("SELECT COUNT(*) FROM ast_tasks WHERE execution_id IN (id,job_id,'run') "
                    + "OR current_attempt_no<>0 OR version<>0"));
            for (String id : schema.jdbc.queryForList("SELECT execution_id FROM ast_tasks", String.class)) {
                assertEquals(id, UUID.fromString(id).toString());
            }
            assertEquals(30, schema.number("SELECT updated_at_ms FROM ast_tasks WHERE id='task'"));
            assertEquals(21, schema.number("SELECT updated_at_ms FROM ast_tasks WHERE id='task-b'"));
            assertEquals(12, schema.number("SELECT updated_at_ms FROM ast_tasks WHERE id='task-c'"));
            assertEquals(0, schema.number("SELECT COUNT(*) FROM ast_task_attempts"));
            assertEquals(0, schema.latest().migrate().migrationsExecuted);
        }
    }

    @Test
    void rejectsEveryUnfinishedOrUnknownLayerBeforeAnyNewDdl() {
        for (String[] invalid : List.of(
                new String[] {"ast_runs", "RUNNING"}, new String[] {"ast_runs", "UNKNOWN"},
                new String[] {"ast_jobs", "WAITING"}, new String[] {"ast_jobs", "UNKNOWN"},
                new String[] {"ast_tasks", "RUNNING"}, new String[] {"ast_tasks", "UNKNOWN"})) {
            try (TestSchema schema = new TestSchema()) {
                schema.v8();
                schema.history();
                schema.jdbc.update("UPDATE " + invalid[0] + " SET status=?", invalid[1]);
                assertThrows(FlywayException.class, () -> schema.latest().migrate(), String.join("/", invalid));
                schema.assertNoNewDdl();
                assertEquals(invalid[1], schema.jdbc.queryForObject("SELECT status FROM " + invalid[0], String.class));
            }
        }
    }

    @Test
    void rejectsOrphanAssociationsBeforeAnyNewDdl() throws SQLException {
        for (String sql : List.of("UPDATE ast_tasks SET job_id='missing-job'", "UPDATE ast_jobs SET run_id='missing-run'",
                "UPDATE ast_runs SET revision=99",
                "UPDATE ast_runs SET workflow_id='missing-workflow',workflow_revision=1")) {
            try (TestSchema schema = new TestSchema()) {
                schema.v8();
                schema.history();
                try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("SET FOREIGN_KEY_CHECKS=0");
                    statement.execute(sql);
                    statement.execute("SET FOREIGN_KEY_CHECKS=1");
                }
                assertThrows(FlywayException.class, () -> schema.latest().migrate(), sql);
                schema.assertNoNewDdl();
            }
        }
    }

    @Test
    void databaseEnforcesLogicalIdentityAndAttemptHistoryConstraints() {
        try (TestSchema schema = new TestSchema()) {
            schema.v8();
            schema.history();
            schema.latest().migrate();
            String executionId = schema.jdbc.queryForObject("SELECT execution_id FROM ast_tasks", String.class);
            assertInvalid(schema, 1062, "INSERT INTO ast_tasks(id,job_id,status,created_at_ms,execution_id,updated_at_ms) "
                    + "VALUES('duplicate','job','SUCCESS',1,'" + executionId + "',1)");
            assertInvalid(schema, 1048, "UPDATE ast_tasks SET execution_id=NULL");
            assertInvalid(schema, 1048, "UPDATE ast_tasks SET updated_at_ms=NULL");
            assertInvalid(schema, 3819, "UPDATE ast_tasks SET current_attempt_no=-1");
            assertInvalid(schema, 3819, "UPDATE ast_tasks SET version=-1");
            schema.jdbc.update(attemptSql("attempt-1", "task", 1));
            assertInvalid(schema, 1062, attemptSql("duplicate-no", "task", 1));
            assertInvalid(schema, 1452, attemptSql("orphan", "missing-task", 1));
            assertInvalid(schema, 3819, attemptSql("zero", "task", 0));
            assertInvalid(schema, 3819, attemptSql("bad-status", "task", 2).replace("'DISPATCHING'", "'INVALID'"));
            assertInvalid(schema, 1048, attemptSql("null-worker", "task", 2).replace("'worker'", "NULL"));
            assertInvalid(schema, 1451, "DELETE FROM ast_tasks WHERE id='task'");
            assertEquals(1, schema.number("SELECT COUNT(*) FROM ast_task_attempts"));
        }
    }

    private static void assertInvalid(TestSchema schema, int expectedErrorCode, String sql) {
        SQLException error = assertThrows(SQLException.class, () -> {
            try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                statement.executeUpdate(sql);
            }
        }, sql);
        assertEquals(expectedErrorCode, error.getErrorCode(), sql);
    }

    private static String attemptSql(String id, String taskId, int number) {
        return "INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,created_at_ms,updated_at_ms) "
                + "VALUES('" + id + "','" + taskId + "'," + number + ",'worker','DISPATCHING',1,1,1)";
    }

    private static final class TestSchema implements AutoCloseable {
        private final String name = "p2m1_migration_" + UUID.randomUUID().toString().replace("-", "");
        private final JdbcTemplate admin;
        private final DriverManagerDataSource source;
        private final JdbcTemplate jdbc;

        private TestSchema() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
            int query = url.indexOf('?');
            String suffix = query < 0 ? "" : url.substring(query);
            String base = query < 0 ? url : url.substring(0, query);
            source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + name + suffix, user, password);
            jdbc = new JdbcTemplate(source);
        }

        private Flyway latest() {
            return Flyway.configure().dataSource(source).target("9").load();
        }

        private void v8() {
            Flyway.configure().dataSource(source).target("8").load().migrate();
        }

        private long number(String sql, Object... args) {
            return jdbc.queryForObject(sql, Long.class, args);
        }

        private void assertNoNewDdl() {
            assertEquals(0, number("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? "
                    + "AND table_name='ast_tasks' AND column_name IN "
                    + "('execution_id','current_attempt_no','updated_at_ms','version')", name));
            assertEquals(0, number("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? "
                    + "AND table_name='ast_task_attempts'", name));
        }

        private void history() {
            jdbc.update("INSERT INTO ast_triggers(id,name,enabled,created_at_ms,updated_at_ms) VALUES('trigger','history',false,1,1)");
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) VALUES('trigger',1,'{}',1)");
            jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,initial_delay_ms,bucket_id) "
                    + "VALUES('schedule','trigger',1,'MANUAL','UTC',0,7)");
            jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) "
                    + "VALUES('occurrence','schedule',1,'WAITING',1,7)");
            jdbc.update("INSERT INTO ast_buckets(id,owner_broker_id,state) VALUES(7,'broker','ACTIVE')");
            jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,finished_at_ms,bucket_id,broker_id) "
                    + "VALUES('run','trigger',1,'SUCCESS',1,30,7,'broker')");
            jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('job','run','SUCCESS')");
            jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms) VALUES('task','job','SUCCESS',10)");
        }

        @Override
        public void close() {
            // The only removable database is the unique one created by this fixture.
            admin.execute("DROP DATABASE " + name);
        }
    }
}
