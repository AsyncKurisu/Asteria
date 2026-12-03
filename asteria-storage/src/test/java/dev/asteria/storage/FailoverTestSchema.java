package dev.asteria.storage;

import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Each test owns its schema; the configured base database is never modified. */
final class FailoverTestSchema implements AutoCloseable {
    static final String NOW = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)";
    final String name = "p4m3_" + UUID.randomUUID().toString().replace("-", "");
    final DriverManagerDataSource source;
    final JdbcTemplate jdbc;
    private final JdbcTemplate admin;
    private final int bucketCount;

    FailoverTestSchema(String version) {
        this(version, 64);
    }

    FailoverTestSchema(String version, int bucketCount) {
        this.bucketCount = bucketCount;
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
        jdbc = new JdbcTemplate(source);
        try {
            migrate(version);
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    void migrate(String version) {
        Flyway.configure().dataSource(source).target(version)
                .placeholders(java.util.Map.of("bucketCount", Integer.toString(bucketCount))).load().migrate();
    }

    long now() {
        return jdbc.queryForObject("SELECT " + NOW, Long.class);
    }

    void expire(int id) {
        jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms=" + NOW + "-1 WHERE id=?", id);
    }

    void terminalHistory() {
        jdbc.update("INSERT INTO ast_triggers(id,name,created_at_ms,updated_at_ms) VALUES('trigger','history',1,1)");
        jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) VALUES('trigger',1,'{}',1)");
        jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,finished_at_ms,bucket_id,broker_id,owner_epoch) "
                + "VALUES('run','trigger',1,'FAILED',1,20,?,'a',4)", BucketAssignment.bucketFor("trigger", 64));
        jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('job','run','FAILED')");
        jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms,finished_at_ms,execution_id,current_attempt_no,updated_at_ms,last_fencing_token,worker_id) "
                + "VALUES('task','job','DEAD',1,20,?,1,20,8,'worker')", UUID.randomUUID().toString());
        jdbc.update("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,finished_at_ms,created_at_ms,updated_at_ms,fencing_token,lease_expire_at_ms,authorizing_bucket_epoch) "
                + "VALUES('attempt','task',1,'worker','LOST',1,20,1,20,7,100,4)");
    }

    @Override
    public void close() {
        admin.execute("DROP DATABASE " + name);
    }
}
