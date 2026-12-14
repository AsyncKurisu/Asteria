package dev.asteria.storage;

import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.*;

class BucketFencingMigrationIT {
    @Test
    void upgradesFromV15ToV16WithoutRewritingExistingOwnership() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "ASTERIA_TEST_MYSQL_URL required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        String name = "p4migration_" + UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try {
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String suffix = query < 0 ? "" : url.substring(query);
            DriverManagerDataSource source = new DriverManagerDataSource(
                    base.substring(0, base.lastIndexOf('/') + 1) + name + suffix, user, password);
            Flyway.configure().dataSource(source).target(MigrationVersion.fromVersion("15")).load().migrate();
            JdbcBucketStore store = new JdbcBucketStore(source);
            store.initialize(64, List.of("a"));
            JdbcTemplate jdbc = new JdbcTemplate(source);
            jdbc.update("UPDATE ast_buckets SET epoch=7 WHERE id=0");
            var before = jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0");
            Flyway.configure().dataSource(source).target(MigrationVersion.fromVersion("16")).load().migrate();
            assertEquals(before, jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0"));
            assertEquals(4, jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns "
                    + "WHERE table_schema=DATABASE() AND ((table_name='ast_runs' AND column_name IN "
                    + "('owner_epoch','feedback_completed_at_ms')) OR (table_name='ast_task_attempts' "
                    + "AND column_name='authorizing_bucket_epoch') OR (table_name='ast_bucket_transfers' "
                    + "AND column_name='source_epoch'))", Integer.class));
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns "
                    + "WHERE table_schema=DATABASE() AND table_name='ast_worker_presence' "
                    + "AND column_name='broker_instance_id'", Integer.class));
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
