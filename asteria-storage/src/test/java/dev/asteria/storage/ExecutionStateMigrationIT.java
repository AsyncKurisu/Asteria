package dev.asteria.storage;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionStateMigrationIT {
    @Test
    void freshInstallAppliesV10AndRepeatedMigrationIsANoop() {
        try (TestSchema schema = new TestSchema()) {
            schema.latest().migrate();
            assertEquals("10", schema.latest().info().current().getVersion().getVersion());
            assertEquals(0, schema.number("SELECT COUNT(*) FROM ast_task_attempts"));
            assertEquals(0, schema.latest().migrate().migrationsExecuted);
        }
    }

    @Test
    void upgradesV9TerminalHistoryWithoutChangingAnyBusinessRowsOrSchema() {
        try (TestSchema schema = new TestSchema()) {
            schema.v9History();
            schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=2,retry_count=3,worker_id='worker',"
                    + "target_worker_id='target',started_at_ms=20,finished_at_ms=30,next_retry_at_ms=35,"
                    + "timeout_at_ms=40,cancel_requested_at_ms=25,result='{\"value\":42}',"
                    + "error_message='old task error',error_stack_trace='task stack',version=7,updated_at_ms=30");
            schema.attempt("attempt-1", 1, "FAILED");
            schema.attempt("attempt-2", 2, "SUCCESS");
            schema.jdbc.update("INSERT INTO ast_workflows(id,name,created_at_ms,updated_at_ms) "
                    + "VALUES('workflow','history dag',1,1)");
            schema.jdbc.update("INSERT INTO ast_workflow_revisions(workflow_id,revision,configuration,published_at_ms) "
                    + "VALUES('workflow',1,'{}',1)");
            schema.jdbc.update("UPDATE ast_runs SET workflow_id='workflow',workflow_revision=1");
            schema.jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,finished_at_ms,"
                    + "bucket_id,broker_id) VALUES('failed-run','trigger',1,'FAILED',1,30,7,'broker')");
            schema.jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('failed-job','failed-run','FAILED')");
            schema.jdbc.update("UPDATE ast_task_attempts SET started_at_ms=20,finished_at_ms=30,"
                    + "error_code='HISTORICAL',error_message='old attempt error',error_stack_trace='attempt stack',"
                    + "cancel_requested_at_ms=25,result='{\"attempt\":1}',updated_at_ms=30");
            schema.jdbc.update("INSERT INTO ast_jobs(id,run_id,status,node_key,node_type) "
                    + "VALUES('blocked','run','BLOCKED','blocked','EXECUTOR')");
            schema.jdbc.update("INSERT INTO ast_tasks(id,job_id,status,worker_id,retry_count,created_at_ms,"
                    + "execution_id,current_attempt_no,updated_at_ms,version) "
                    + "VALUES('legacy','job','FAILED','legacy-worker',4,1,?,0,30,0)", UUID.randomUUID().toString());
            // A retry can clear the compatibility mirror before a later logical terminal failure.
            schema.jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms,execution_id,"
                    + "current_attempt_no,updated_at_ms,version) VALUES('cleaned','job','FAILED',1,?,1,30,2)",
                    UUID.randomUUID().toString());
            schema.jdbc.update("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,"
                    + "dispatched_at_ms,finished_at_ms,created_at_ms,updated_at_ms) "
                    + "VALUES('cleaned-attempt','cleaned',1,'previous-worker','TIMED_OUT',1,30,1,30)");
            Map<String, Object> beforeRows = schema.businessRows();
            Map<String, String> beforeSchema = schema.businessSchema();

            assertEquals(1, schema.latest().migrate().migrationsExecuted);

            assertEquals("10", schema.latest().info().current().getVersion().getVersion());
            assertEquals(beforeRows, schema.businessRows());
            assertEquals(beforeSchema, schema.businessSchema());
        }
    }

    @Test
    void rejectsUnfinishedAndUnknownAtEveryLayerIncludingOldNoncurrentAttempts() {
        for (String[] invalid : List.of(
                new String[] {"ast_runs", "RUNNING"}, new String[] {"ast_runs", "UNKNOWN"},
                new String[] {"ast_jobs", "WAITING"}, new String[] {"ast_jobs", "UNKNOWN"},
                new String[] {"ast_tasks", "RUNNING"}, new String[] {"ast_tasks", "UNKNOWN"},
                new String[] {"ast_task_attempts", "DISPATCHING"},
                new String[] {"ast_task_attempts", "DISPATCHED"},
                new String[] {"ast_task_attempts", "RUNNING"},
                new String[] {"ast_task_attempts", "CANCEL_REQUESTED"},
                new String[] {"ast_task_attempts", "UNKNOWN"})) {
            try (TestSchema schema = new TestSchema()) {
                schema.v9History();
                schema.terminalAttemptHistory();
                schema.jdbc.update("UPDATE " + invalid[0] + " SET status=?"
                        + (invalid[0].equals("ast_task_attempts") ? " WHERE attempt_no=1" : ""), invalid[1]);
                schema.assertRejectedWithoutBusinessChanges(String.join("/", invalid));
            }
        }
    }

    @Test
    void rejectsBrokenCurrentAttemptPointersAndWorkerMirrors() {
        for (String corrupt : List.of(
                "UPDATE ast_tasks SET current_attempt_no=0",
                "UPDATE ast_tasks SET current_attempt_no=3",
                "UPDATE ast_tasks SET current_attempt_no=1",
                "DELETE FROM ast_task_attempts WHERE attempt_no=2",
                "DELETE FROM ast_task_attempts",
                "UPDATE ast_tasks SET worker_id='different-worker'",
                "UPDATE ast_tasks SET execution_id='not-a-uuid'",
                "UPDATE ast_tasks SET execution_id='1-1-1-1-1'")) {
            try (TestSchema schema = new TestSchema()) {
                schema.v9History();
                schema.terminalAttemptHistory();
                schema.jdbc.execute(corrupt);
                schema.assertRejectedWithoutBusinessChanges(corrupt);
            }
        }
    }

    @Test
    void rejectsBrokenParentAndPublishedRevisionAssociations() throws SQLException {
        for (String corrupt : List.of(
                "UPDATE ast_task_attempts SET task_id='missing-task' WHERE attempt_no=1",
                "UPDATE ast_tasks SET job_id='missing-job'",
                "UPDATE ast_jobs SET run_id='missing-run'",
                "UPDATE ast_runs SET revision=99",
                "UPDATE ast_runs SET workflow_id='missing-workflow',workflow_revision=1")) {
            try (TestSchema schema = new TestSchema()) {
                schema.v9History();
                schema.terminalAttemptHistory();
                try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("SET FOREIGN_KEY_CHECKS=0");
                    statement.execute(corrupt);
                    statement.execute("SET FOREIGN_KEY_CHECKS=1");
                }
                schema.assertRejectedWithoutBusinessChanges(corrupt);
            }
        }
    }

    @Test
    void rejectsExecutionIdsBorrowedFromOrdinaryAssociationIds() throws SQLException {
        for (String layer : List.of("task", "job", "run")) {
            try (TestSchema schema = new TestSchema()) {
                schema.v9History();
                schema.terminalAttemptHistory();
                String executionId = schema.jdbc.queryForObject("SELECT execution_id FROM ast_tasks", String.class);
                try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("SET FOREIGN_KEY_CHECKS=0");
                    if (layer.equals("task")) {
                        statement.executeUpdate("UPDATE ast_tasks SET id='" + executionId + "'");
                        statement.executeUpdate("UPDATE ast_task_attempts SET task_id='" + executionId + "'");
                    } else if (layer.equals("job")) {
                        statement.executeUpdate("UPDATE ast_jobs SET id='" + executionId + "'");
                        statement.executeUpdate("UPDATE ast_tasks SET job_id='" + executionId + "'");
                    } else {
                        statement.executeUpdate("UPDATE ast_runs SET id='" + executionId + "'");
                        statement.executeUpdate("UPDATE ast_jobs SET run_id='" + executionId + "'");
                    }
                    statement.execute("SET FOREIGN_KEY_CHECKS=1");
                }
                schema.assertRejectedWithoutBusinessChanges(layer);
            }
        }
    }

    @Test
    void normalRestartDoesNotRecheckNewM2UnknownExecutions() {
        try (TestSchema schema = new TestSchema()) {
            schema.v9History();
            schema.latest().migrate();
            assertEquals("10", schema.latest().info().current().getVersion().getVersion());
            schema.terminalAttemptHistory();
            schema.jdbc.update("UPDATE ast_runs SET status='UNKNOWN',finished_at_ms=NULL");
            schema.jdbc.update("UPDATE ast_jobs SET status='UNKNOWN'");
            schema.jdbc.update("UPDATE ast_tasks SET status='UNKNOWN',finished_at_ms=NULL");
            schema.jdbc.update("UPDATE ast_task_attempts SET status='UNKNOWN',finished_at_ms=NULL WHERE attempt_no=2");
            Map<String, Object> before = schema.businessRows();

            assertEquals(0, schema.latest().migrate().migrationsExecuted);
            assertEquals(before, schema.businessRows());
        }
    }

    private static final class TestSchema implements AutoCloseable {
        private final String name = "p2m2_migration_" + UUID.randomUUID().toString().replace("-", "");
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
            source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + name + suffix,
                    user, password);
            jdbc = new JdbcTemplate(source);
        }

        private Flyway latest() {
            return Flyway.configure().dataSource(source).target("10").load();
        }

        private void v9History() {
            Flyway.configure().dataSource(source).target("9").load().migrate();
            jdbc.update("INSERT INTO ast_triggers(id,name,enabled,created_at_ms,updated_at_ms) "
                    + "VALUES('trigger','history',false,1,1)");
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) "
                    + "VALUES('trigger',1,'{}',1)");
            jdbc.update("INSERT INTO ast_buckets(id,owner_broker_id,state) VALUES(7,'broker','ACTIVE')");
            jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,initial_delay_ms,bucket_id) "
                    + "VALUES('schedule','trigger',1,'MANUAL','UTC',0,7)");
            jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) "
                    + "VALUES('occurrence','schedule',1,'WAITING',1,7)");
            jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,finished_at_ms,bucket_id,broker_id) "
                    + "VALUES('run','trigger',1,'SUCCESS',1,30,7,'broker')");
            jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('job','run','SUCCESS')");
            jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms,execution_id,current_attempt_no,"
                    + "updated_at_ms,version) VALUES('task','job','SUCCESS',10,?,0,30,0)", UUID.randomUUID().toString());
        }

        private void terminalAttemptHistory() {
            jdbc.update("UPDATE ast_tasks SET current_attempt_no=2,worker_id='worker'");
            attempt("attempt-1", 1, "FAILED");
            attempt("attempt-2", 2, "SUCCESS");
        }

        private void attempt(String id, int number, String status) {
            jdbc.update("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,"
                    + "finished_at_ms,created_at_ms,updated_at_ms) VALUES(?,'task',?,'worker',?,1,30,1,30)",
                    id, number, status);
        }

        private long number(String sql) {
            return jdbc.queryForObject(sql, Long.class);
        }

        private List<String> businessTables() {
            return jdbc.queryForList("SELECT table_name FROM information_schema.tables "
                    + "WHERE table_schema=? AND LEFT(table_name,4)='ast_' ORDER BY table_name", String.class, name);
        }

        private Map<String, Object> businessRows() {
            Map<String, Object> result = new LinkedHashMap<>();
            for (String table : businessTables()) {
                List<Map<String, Object>> rows = jdbc.queryForList("SELECT * FROM " + table);
                rows.sort(java.util.Comparator.comparing(Object::toString));
                result.put(table, rows);
            }
            return result;
        }

        private Map<String, String> businessSchema() {
            Map<String, String> result = new LinkedHashMap<>();
            for (String table : businessTables()) {
                result.put(table, jdbc.queryForObject("SHOW CREATE TABLE " + table,
                        (rows, index) -> rows.getString(2)));
            }
            return result;
        }

        private void assertRejectedWithoutBusinessChanges(String reason) {
            Map<String, Object> rows = businessRows();
            Map<String, String> ddl = businessSchema();
            FlywayException error = assertThrows(FlywayException.class, () -> latest().migrate(), reason);
            Throwable cause = error;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertTrue(cause.getMessage().contains("P2-M2 upgrade rejected"), cause.toString());
            assertEquals(rows, businessRows(), reason);
            assertEquals(ddl, businessSchema(), reason);
            assertEquals(0, number("SELECT COUNT(*) FROM flyway_schema_history WHERE version='10' AND success=1"));
        }

        @Override
        public void close() {
            // Only this fixture's generated schema may be removed.
            admin.execute("DROP DATABASE " + name);
        }
    }
}
