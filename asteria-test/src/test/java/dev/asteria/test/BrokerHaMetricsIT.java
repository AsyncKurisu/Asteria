package dev.asteria.test;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Real MySQL proves audit rows obey the mutation's transaction, rather than observing rolled-back work. */
class BrokerHaMetricsIT {
    @Test
    void statementAuditIsInvisibleUntilCommitAndDisappearsOnRollback() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "Real MySQL is required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        String schema = "m6_metrics_" + UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + schema);
        int query = url.indexOf('?');
        String base = query < 0 ? url : url.substring(0, query);
        String suffix = query < 0 ? "" : url.substring(query);
        DriverManagerDataSource source = new DriverManagerDataSource(
                base.substring(0, base.lastIndexOf('/') + 1) + schema + suffix, user, password);
        JdbcTemplate observer = new JdbcTemplate(source);
        try {
            observer.execute("CREATE TABLE ast_buckets(id INT PRIMARY KEY,owner_broker_id VARCHAR(128),"
                    + "owner_instance_id VARCHAR(64),epoch BIGINT,state VARCHAR(32),lease_expire_at_ms BIGINT) ENGINE=InnoDB");
            observer.execute("CREATE TABLE ast_runs(id VARCHAR(64) PRIMARY KEY,broker_id VARCHAR(128),owner_epoch BIGINT,status VARCHAR(32)) ENGINE=InnoDB");
            observer.execute("CREATE TABLE ast_task_attempts(id VARCHAR(64) PRIMARY KEY,task_id VARCHAR(64),"
                    + "attempt_no INT,status VARCHAR(32),fencing_token BIGINT,dispatched_at_ms BIGINT,lease_expire_at_ms BIGINT) ENGINE=InnoDB");
            observer.execute("CREATE TABLE ast_jobs(id VARCHAR(64) PRIMARY KEY,status VARCHAR(32)) ENGINE=InnoDB");
            observer.execute("CREATE TABLE ast_tasks(id VARCHAR(64) PRIMARY KEY,status VARCHAR(32)) ENGINE=InnoDB");
            BrokerHaMetrics.installAudits(observer);
            observer.update("INSERT INTO ast_buckets VALUES(1,'old','i1',4,'ACTIVE',12345)");
            try (var mutation = source.getConnection()) {
                mutation.setAutoCommit(false);
                try (var sql = mutation.createStatement()) {
                    sql.executeUpdate("UPDATE ast_buckets SET owner_broker_id='new',owner_instance_id='i2',epoch=5,state='RECOVERING' WHERE id=1");
                    assertEquals(0, observer.queryForObject("SELECT COUNT(*) FROM test_ha_bucket_events", Integer.class));
                    mutation.rollback();
                    assertEquals(0, observer.queryForObject("SELECT COUNT(*) FROM test_ha_bucket_events", Integer.class));
                    sql.executeUpdate("UPDATE ast_buckets SET lease_expire_at_ms=23456 WHERE id=1");
                    mutation.commit();
                    sql.executeUpdate("UPDATE ast_buckets SET owner_broker_id='new',owner_instance_id='i2',epoch=5,state='RECOVERING' WHERE id=1");
                    assertEquals(0, observer.queryForObject("SELECT COUNT(*) FROM test_ha_bucket_events", Integer.class));
                    mutation.commit();
                }
            }
            var claim = observer.queryForMap("SELECT * FROM test_ha_bucket_events");
            assertEquals(23456L, ((Number) claim.get("old_expire_at_ms")).longValue(), "Capture the final renewed expiry, not the original snapshot");
            assertEquals(4L, ((Number) claim.get("old_epoch")).longValue());
            assertEquals(5L, ((Number) claim.get("new_epoch")).longValue());
            assertTrue(((Number) claim.get("statement_at_ms")).longValue() > 23456);
            observer.update("INSERT INTO ast_task_attempts VALUES('a','t',1,'RUNNING',7,100,1000)");
            observer.update("UPDATE ast_task_attempts SET status='LOST' WHERE id='a'");
            assertEquals(2, observer.queryForObject("SELECT COUNT(*) FROM test_ha_attempt_events", Integer.class));
        } finally {
            admin.execute("DROP DATABASE " + schema);
        }
    }
}
