package dev.asteria.storage;

import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.*;

class BucketFencingMigrationPreflightIT {
    @Test
    void unfinishedAndUnknownRunsAreRejectedBeforeDdl() {
        for (String state : new String[] {"READY", "UNKNOWN"}) {
            try (Schema schema = new Schema()) {
                schema.trigger();
                schema.jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,bucket_id) "
                        + "VALUES('run','trigger',1,?,1,?)", state, BucketAssignment.bucketFor("trigger", 64));
                assertThrows(RuntimeException.class, () -> Flyway.configure().dataSource(schema.source).load().migrate());
                assertEquals(state, schema.jdbc.queryForObject("SELECT status FROM ast_runs WHERE id='run'", String.class));
                schema.assertNoDdl();
            }
        }
    }

    @Test
    void pendingFeedbackWithManualRetryCannotInventFirstCompletion() {
        try (Schema schema = new Schema()) {
            schema.trigger();
            schema.jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,interval_ms,initial_delay_ms,bucket_id) "
                    + "VALUES('schedule','trigger',1,'FIXED_DELAY','UTC',1000,0,?)", BucketAssignment.bucketFor("schedule", 64));
            schema.jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) "
                    + "VALUES('occurrence','schedule',1,'TRIGGERED',1,?)", BucketAssignment.bucketFor("occurrence", 64));
            schema.jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,finished_at_ms,occurrence_id,bucket_id,schedule_feedback_consumed) "
                    + "VALUES('run','trigger',1,'FAILED',1,10,'occurrence',?,FALSE)", BucketAssignment.bucketFor("occurrence", 64));
            schema.jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('job','run','FAILED')");
            schema.jdbc.update("INSERT INTO ast_tasks(id,job_id,status,execution_id,created_at_ms,updated_at_ms) "
                    + "VALUES('task','job','DEAD',?,1,10)", UUID.randomUUID().toString());
            schema.jdbc.update("INSERT INTO ast_task_manual_retries(id,task_id,requested_at_ms,broker_id,reason,source_version,previous_attempt_no,previous_dead_at_ms) "
                    + "VALUES('retry','task',2,'a','repair',0,0,1)");
            RuntimeException failure = assertThrows(RuntimeException.class,
                    () -> Flyway.configure().dataSource(schema.source).load().migrate());
            Throwable cause = failure;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertTrue(cause.getMessage().contains("Pending fixed-delay feedback has no proven first completion"));
            assertEquals(10L, schema.jdbc.queryForObject("SELECT finished_at_ms FROM ast_runs WHERE id='run'", Long.class));
            assertEquals(1, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_manual_retries WHERE id='retry'", Integer.class));
            schema.assertNoDdl();
        }
    }

    private static final class Schema implements AutoCloseable {
        private final String name = "p4preflight_" + UUID.randomUUID().toString().replace("-", "");
        private final JdbcTemplate admin;
        private final DriverManagerDataSource source;
        private final JdbcTemplate jdbc;

        private Schema() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String suffix = query < 0 ? "" : url.substring(query);
            source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + name + suffix, user, password);
            Flyway.configure().dataSource(source).target(MigrationVersion.fromVersion("15")).load().migrate();
            jdbc = new JdbcTemplate(source);
        }

        private void trigger() {
            jdbc.update("INSERT INTO ast_triggers(id,name,created_at_ms,updated_at_ms) VALUES('trigger','test',1,1)");
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) VALUES('trigger',1,'{}',1)");
        }

        private void assertNoDdl() {
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() "
                    + "AND table_name='ast_runs' AND column_name='owner_epoch'", Integer.class));
        }

        @Override
        public void close() {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
