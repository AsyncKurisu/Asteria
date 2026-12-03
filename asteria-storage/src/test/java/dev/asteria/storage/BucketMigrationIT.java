package dev.asteria.storage;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class BucketMigrationIT {
    @Test
    void rejectsUnknownBeforeDdlThenBackfillsHistoryWithJavaHash() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
        DriverManagerDataSource admin = new DriverManagerDataSource(url,
                System.getenv("ASTERIA_TEST_MYSQL_USER"), System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
        String schema = "m10_migration_" + UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate adminJdbc = new JdbcTemplate(admin);
        adminJdbc.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        String base = url.substring(0, url.lastIndexOf('/') + 1);
        DriverManagerDataSource source = new DriverManagerDataSource(base + schema,
                System.getenv("ASTERIA_TEST_MYSQL_USER"), System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
        try {
            Flyway.configure().dataSource(source).target("7").load().migrate();
            JdbcTemplate jdbc = new JdbcTemplate(source);
            jdbc.update("INSERT INTO ast_triggers(id,name,enabled,created_at_ms,updated_at_ms) VALUES('trigger','migration',true,0,0)");
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) VALUES('trigger',1,'{}',0)");
            jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,initial_delay_ms) VALUES('schedule','trigger',1,'MANUAL','UTC',0)");
            jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms) VALUES('occurrence','schedule',0,'WAITING',0)");
            jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms) VALUES('manual','trigger',1,'UNKNOWN',0)");
            Flyway upgrade = Flyway.configure().dataSource(source).target("8").placeholders(Map.of("bucketCount", "63")).load();
            assertThrows(FlywayException.class, upgrade::migrate);
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name='ast_buckets'", Integer.class, schema));
            jdbc.update("UPDATE ast_runs SET status='SUCCESS'");
            jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,occurrence_id) VALUES('scheduled','trigger',1,'SUCCESS',0,'occurrence')");
            upgrade.repair();
            upgrade.migrate();
            assertEquals(BucketAssignment.bucketFor("schedule", 63), jdbc.queryForObject("SELECT bucket_id FROM ast_schedules", Integer.class));
            assertEquals(BucketAssignment.bucketFor("occurrence", 63), jdbc.queryForObject("SELECT bucket_id FROM ast_occurrences", Integer.class));
            assertEquals(BucketAssignment.bucketFor("trigger", 63), jdbc.queryForObject("SELECT bucket_id FROM ast_runs WHERE id='manual'", Integer.class));
            assertEquals(BucketAssignment.bucketFor("occurrence", 63), jdbc.queryForObject("SELECT bucket_id FROM ast_runs WHERE id='scheduled'", Integer.class));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE broker_id IS NOT NULL", Integer.class));
        } finally {
            adminJdbc.execute("DROP DATABASE " + schema);
        }
    }
}
