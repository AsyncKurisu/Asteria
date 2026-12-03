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

class AttemptLeaseMigrationIT {
    @Test
    void freshInstallCreatesLeaseSchemaAndRestartIsNoop() {
        try (TestSchema schema = new TestSchema()) {
            schema.latest().migrate();
            assertEquals("12", schema.latest().info().current().getVersion().getVersion());
            assertEquals(1, schema.number("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? AND table_name='ast_tasks' AND column_name='last_fencing_token' AND is_nullable='NO' AND column_default='0'", schema.name));
            assertEquals(2, schema.number("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? AND table_name='ast_task_attempts' AND column_name IN ('fencing_token','lease_expire_at_ms') AND is_nullable='YES'", schema.name));
            assertEquals(0, schema.latest().migrate().migrationsExecuted);
        }
    }

    @Test
    void v11UpgradePreservesEveryHistoricalValueAndDoesNotInventTokens() {
        try (TestSchema schema = new TestSchema()) {
            schema.v11History();
            schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=2,worker_id='worker',version=9,retry_count=4,dead_at_ms=40");
            schema.attempt("attempt-1", 1, "FAILED");
            schema.attempt("attempt-2", 2, "TIMED_OUT");
            schema.jdbc.update("INSERT INTO ast_task_manual_retries(id,task_id,requested_at_ms,broker_id,reason,source_version,previous_attempt_no,previous_dead_at_ms) VALUES('audit','task',50,'broker','operator retry',7,1,40)");
            Map<String,Object> before = schema.businessRows();
            assertEquals(1, schema.latest().migrate().migrationsExecuted);
            Map<String,Object> after = schema.businessRows();
            for (String table : schema.tables()) {
                List<Map<String,Object>> rows = (List<Map<String,Object>>) after.get(table);
                for (Map<String,Object> row : rows) {
                    if (table.equals("ast_tasks")) assertEquals(0L, ((Number) row.remove("last_fencing_token")).longValue());
                    if (table.equals("ast_task_attempts")) {
                        assertNull(row.remove("fencing_token"));
                        assertNull(row.remove("lease_expire_at_ms"));
                    }
                }
            }
            assertEquals(before, after);
            schema.jdbc.update("UPDATE ast_runs SET status='UNKNOWN'");
            schema.jdbc.update("UPDATE ast_tasks SET status='RUNNING'");
            Map<String,Object> restart = schema.businessRows();
            assertEquals(0, schema.latest().migrate().migrationsExecuted);
            assertEquals(restart, schema.businessRows());
        }
    }

    @Test
    void enforcesLeasePairPositiveTokenExpiryAndPerTaskUniqueness() {
        try (TestSchema schema = new TestSchema()) {
            schema.v11History();
            schema.attempt("attempt-1", 1, "FAILED");
            schema.attempt("attempt-2", 2, "FAILED");
            schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=2");
            schema.latest().migrate();
            for (String update : List.of(
                    "UPDATE ast_tasks SET last_fencing_token=-1",
                    "UPDATE ast_task_attempts SET fencing_token=1 WHERE id='attempt-1'",
                    "UPDATE ast_task_attempts SET lease_expire_at_ms=20 WHERE id='attempt-1'",
                    "UPDATE ast_task_attempts SET fencing_token=0,lease_expire_at_ms=20 WHERE id='attempt-1'",
                    "UPDATE ast_task_attempts SET fencing_token=-1,lease_expire_at_ms=20 WHERE id='attempt-1'",
                    "UPDATE ast_task_attempts SET fencing_token=1,lease_expire_at_ms=10 WHERE id='attempt-1'",
                    "UPDATE ast_task_attempts SET fencing_token=1,lease_expire_at_ms=9 WHERE id='attempt-1'")) {
                org.springframework.dao.DataAccessException rejected = assertThrows(
                        org.springframework.dao.DataAccessException.class, () -> schema.jdbc.update(update), update);
                assertInstanceOf(SQLException.class, rejected.getMostSpecificCause());
                assertEquals(3819, ((SQLException) rejected.getMostSpecificCause()).getErrorCode(), update);
            }
            schema.jdbc.update("UPDATE ast_task_attempts SET fencing_token=1,lease_expire_at_ms=20 WHERE id='attempt-1'");
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class, () -> schema.jdbc.update("UPDATE ast_task_attempts SET fencing_token=1,lease_expire_at_ms=30 WHERE id='attempt-2'"));
            schema.jdbc.update("UPDATE ast_task_attempts SET fencing_token=2,lease_expire_at_ms=30 WHERE id='attempt-2'");
            assertThrows(org.springframework.dao.DuplicateKeyException.class, () -> schema.attempt("duplicate-no", 1, "FAILED"));
            schema.jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms,execution_id,current_attempt_no,updated_at_ms,version) VALUES('other','job','SUCCESS',10,?,0,30,0)", UUID.randomUUID().toString());
            schema.jdbc.update("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,created_at_ms,updated_at_ms,fencing_token,lease_expire_at_ms) VALUES('other-attempt','other',1,'worker','SUCCESS',10,10,30,1,20)");
        }
    }

    @Test
    void rejectsUnfinishedAndUnknownIncludingNoncurrentAttemptBeforeDdl() {
        for (String[] invalid : List.of(
                new String[] {"ast_runs", "RUNNING"}, new String[] {"ast_runs", "UNKNOWN"},
                new String[] {"ast_jobs", "WAITING"}, new String[] {"ast_jobs", "UNKNOWN"},
                new String[] {"ast_tasks", "RETRY_WAIT"}, new String[] {"ast_tasks", "UNKNOWN"},
                new String[] {"ast_task_attempts", "DISPATCHING"}, new String[] {"ast_task_attempts", "DISPATCHED"},
                new String[] {"ast_task_attempts", "RUNNING"}, new String[] {"ast_task_attempts", "CANCEL_REQUESTED"},
                new String[] {"ast_task_attempts", "UNKNOWN"})) {
            try (TestSchema schema = new TestSchema()) {
                schema.v11History();
                schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=2,worker_id='worker'");
                schema.attempt("attempt-1", 1, "FAILED");
                schema.attempt("attempt-2", 2, "FAILED");
                schema.jdbc.update("UPDATE " + invalid[0] + " SET status=?" + (invalid[0].equals("ast_task_attempts") ? " WHERE attempt_no=1" : ""), invalid[1]);
                schema.assertRejectedWithoutBusinessChanges(String.join("/", invalid));
            }
        }
    }

    @Test
    void rejectsBrokenAssociationsCurrentPointerAndExecutionIdentityBeforeDdl() throws SQLException {
        for (String corrupt : List.of(
                "UPDATE ast_task_attempts SET task_id='missing-task'",
                "UPDATE ast_tasks SET job_id='missing-job'",
                "UPDATE ast_jobs SET run_id='missing-run'",
                "UPDATE ast_runs SET revision=99",
                "UPDATE ast_runs SET workflow_id='missing-workflow',workflow_revision=1",
                "UPDATE ast_tasks SET current_attempt_no=0",
                "UPDATE ast_tasks SET current_attempt_no=2",
                "UPDATE ast_tasks SET worker_id='different-worker'",
                "UPDATE ast_tasks SET execution_id='not-a-uuid'")) {
            try (TestSchema schema = new TestSchema()) {
                schema.v11History();
                schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=1,worker_id='worker'");
                schema.attempt("attempt-1", 1, "FAILED");
                try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("SET FOREIGN_KEY_CHECKS=0");
                    statement.execute(corrupt);
                    statement.execute("SET FOREIGN_KEY_CHECKS=1");
                }
                schema.assertRejectedWithoutBusinessChanges(corrupt);
            }
        }
    }

    private static final class TestSchema implements AutoCloseable {
        private final String name = "p3m1_migration_" + UUID.randomUUID().toString().replace("-", "");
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
            return Flyway.configure().dataSource(source).target("12").load();
        }

        private void v11History() {
            Flyway.configure().dataSource(source).target("11").load().migrate();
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
                    + "VALUES('run','trigger',1,'FAILED',1,30,7,'broker')");
            jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('job','run','FAILED')");
            jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms,finished_at_ms,execution_id,"
                    + "current_attempt_no,updated_at_ms,version) VALUES('task','job','DEAD',10,30,?,0,30,0)",
                    UUID.randomUUID().toString());
        }

        private void attempt(String id, int number, String status) {
            jdbc.update("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,"
                    + "started_at_ms,finished_at_ms,error_code,error_message,result,error_stack_trace,"
                    + "cancel_requested_at_ms,created_at_ms,updated_at_ms) "
                    + "VALUES(?,'task',?,'worker',?,10,20,30,'ERROR','attempt failure','{\"value\":1}','stack',25,10,30)",
                    id, number, status);
        }

        private long number(String sql, Object... args) {
            return jdbc.queryForObject(sql, Long.class, args);
        }

        private List<String> tables() {
            return jdbc.queryForList("SELECT table_name FROM information_schema.tables "
                    + "WHERE table_schema=? AND LEFT(table_name,4)='ast_' ORDER BY table_name", String.class, name);
        }

        private Map<String, Object> relatedRows() {
            Map<String, Object> result = new LinkedHashMap<>();
            for (String table : List.of("ast_triggers", "ast_trigger_revisions", "ast_jobs", "ast_schedules",
                    "ast_occurrences", "ast_buckets")) {
                result.put(table, jdbc.queryForList("SELECT * FROM " + table + " ORDER BY 1"));
            }
            result.put("ast_runs", jdbc.queryForList("SELECT id,trigger_id,revision,status,created_at_ms,"
                    + "finished_at_ms,workflow_id,workflow_revision,bucket_id,broker_id FROM ast_runs ORDER BY id"));
            return result;
        }

        private Map<String, Object> businessRows() {
            Map<String, Object> result = new LinkedHashMap<>();
            for (String table : tables()) {
                List<Map<String, Object>> rows = jdbc.queryForList("SELECT * FROM " + table);
                rows.sort(java.util.Comparator.comparing(Object::toString));
                result.put(table, rows);
            }
            return result;
        }

        private Map<String, String> businessSchema() {
            Map<String, String> result = new LinkedHashMap<>();
            for (String table : tables()) {
                result.put(table, jdbc.queryForObject("SHOW CREATE TABLE " + table, (rows, index) -> rows.getString(2)));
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
            assertTrue(cause.getMessage().contains("upgrade rejected"), cause.toString());
            assertEquals(rows, businessRows(), reason);
            assertEquals(ddl, businessSchema(), reason);
            assertEquals(0, number("SELECT COUNT(*) FROM flyway_schema_history WHERE version='12' AND success=1"));
        }

        @Override
        public void close() {
            // Only this fixture's generated schema may be removed.
            admin.execute("DROP DATABASE " + name);
        }
    }
}
