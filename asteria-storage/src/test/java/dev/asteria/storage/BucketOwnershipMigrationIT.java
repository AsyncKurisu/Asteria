package dev.asteria.storage;

import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.*;

class BucketOwnershipMigrationIT {
    @Test
    void freshInstallAddsConstrainedOwnershipColumnsAndIndexes() {
        try (Schema schema = new Schema()) {
            schema.latest().migrate();
            assertEquals("15", schema.latest().info().current().getVersion().getVersion());
            assertEquals(4, schema.count("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? "
                    + "AND table_name='ast_buckets' AND column_name IN "
                    + "('epoch','owner_instance_id','lease_expire_at_ms','updated_at_ms')", schema.name));
            assertEquals(3, schema.count("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? "
                    + "AND table_name='ast_buckets' AND column_name IN "
                    + "('epoch','lease_expire_at_ms','updated_at_ms') AND is_nullable='NO' AND column_default IS NULL", schema.name));
            assertEquals("state,lease_expire_at_ms,id", schema.index("idx_bucket_lease_expiry"));
            assertEquals("owner_broker_id,owner_instance_id,state,id", schema.index("idx_bucket_owner_instance"));
            assertEquals(0, schema.latest().migrate().migrationsExecuted);
        }
    }

    @Test
    void upgradePreservesManualMappingAndTerminalHistory() {
        try (Schema schema = new Schema()) {
            schema.history();
            List<java.util.Map<String, Object>> before = schema.jdbc.queryForList(
                    "SELECT id,owner_broker_id,state,transfer_id FROM ast_buckets ORDER BY id");
            long beforeTime = schema.now();
            schema.latest().migrate();
            long afterTime = schema.now();
            assertEquals(before, schema.jdbc.queryForList(
                    "SELECT id,owner_broker_id,state,transfer_id FROM ast_buckets ORDER BY id"));
            assertEquals(64, schema.count("SELECT COUNT(*) FROM ast_buckets WHERE epoch=1 "
                    + "AND owner_instance_id IS NULL AND updated_at_ms BETWEEN ? AND ? "
                    + "AND lease_expire_at_ms=updated_at_ms+30000", beforeTime, afterTime));
            assertEquals(2, schema.count("SELECT COUNT(*) FROM ast_brokers WHERE status='OFFLINE' AND instance_id IS NULL"));
            assertEquals("LOST", schema.jdbc.queryForObject("SELECT status FROM ast_task_attempts", String.class));
            assertEquals(8L, schema.jdbc.queryForObject("SELECT last_fencing_token FROM ast_tasks", Long.class));
            assertEquals("WAITING", schema.jdbc.queryForObject("SELECT status FROM ast_occurrences", String.class));
            assertThrows(org.springframework.dao.DataAccessException.class,
                    () -> schema.jdbc.update("UPDATE ast_buckets SET epoch=0 WHERE id=0"));
        }
    }

    @Test
    void rejectsInvalidStateAssociationsAndMappingBeforeDdl() throws Exception {
        for (String corrupt : List.of(
                "UPDATE ast_runs SET status='UNKNOWN'",
                "UPDATE ast_task_attempts SET status='UNKNOWN'",
                "UPDATE ast_tasks SET current_attempt_no=2",
                "UPDATE ast_tasks SET last_fencing_token=7",
                "UPDATE ast_runs SET revision=99",
                "DELETE FROM ast_buckets WHERE id=63",
                "UPDATE ast_buckets SET state='DRAINING' WHERE id=0",
                "UPDATE ast_buckets SET owner_broker_id='' WHERE id=0",
                "UPDATE ast_occurrences SET status='CLAIMED'")) {
            try (Schema schema = new Schema()) {
                schema.history();
                try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("SET FOREIGN_KEY_CHECKS=0");
                    statement.executeUpdate(corrupt);
                }
                schema.assertRejected(corrupt);
            }
        }
    }

    @Test
    void rejectsActiveBrokerIdentityWithoutReleasingItsLock() {
        try (Schema schema = new Schema()) {
            schema.history();
            try (BrokerIdentityLock held = new BrokerIdentityLock(schema.source, "broker-a")) {
                schema.assertRejected("active broker");
                assertTrue(held.isValid());
            }
        }
    }

    @Test
    void acceptsLegacyTaskWithoutAttemptAndTerminalNonLostAttempt() {
        for (boolean legacy : List.of(true, false)) {
            try (Schema schema = new Schema()) {
                schema.history();
                if (legacy) {
                    schema.jdbc.update("DELETE FROM ast_task_attempts");
                    schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=0,last_fencing_token=0,worker_id=NULL");
                } else {
                    schema.jdbc.update("UPDATE ast_task_attempts SET status='FAILED'");
                    schema.jdbc.update("UPDATE ast_tasks SET last_fencing_token=7");
                }
                schema.latest().migrate();
                assertEquals(legacy ? 0 : 1, schema.count("SELECT COUNT(*) FROM ast_task_attempts"));
            }
        }
    }

    @Test
    void rejectsUnfinishedTransferBeforeDdl() {
        try (Schema schema = new Schema()) {
            schema.history();
            schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms) VALUES(?,0,'broker-a','broker-b','DRAINING',1)", UUID.randomUUID().toString());
            schema.assertRejected("unfinished transfer");
        }
    }

    private static final class Schema implements AutoCloseable {
        private final String name = "p4m1_" + UUID.randomUUID().toString().replace("-", "");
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
            String suffix = query < 0 ? "" : url.substring(query);
            String base = query < 0 ? url : url.substring(0, query);
            source = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1) + name + suffix,
                    user, password);
            jdbc = new JdbcTemplate(source);
        }

        private Flyway latest() {
            return Flyway.configure().dataSource(source).target("15").load();
        }

        private void history() {
            Flyway.configure().dataSource(source).target("14").load().migrate();
            jdbc.update("UPDATE ast_cluster_config SET initial_brokers=JSON_ARRAY('broker-a','broker-b')");
            jdbc.update("INSERT INTO ast_brokers VALUES('broker-a','a','ONLINE',10),('broker-b','b','ONLINE',11)");
            for (int i = 0; i < 64; i++) {
                jdbc.update("INSERT INTO ast_buckets(id,owner_broker_id,state) VALUES(?,?,'ACTIVE')",
                        i, i % 3 == 0 ? "broker-b" : "broker-a");
            }
            jdbc.update("INSERT INTO ast_triggers(id,name,enabled,created_at_ms,updated_at_ms) VALUES('trigger','history',false,1,1)");
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id,revision,configuration,published_at_ms) VALUES('trigger',1,'{}',1)");
            jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,initial_delay_ms,bucket_id) VALUES('schedule','trigger',1,'MANUAL','UTC',0,?)", BucketAssignment.bucketFor("schedule", 64));
            jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) VALUES('occurrence','schedule',1,'WAITING',1,?)", BucketAssignment.bucketFor("occurrence", 64));
            jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,status,created_at_ms,finished_at_ms,bucket_id,broker_id) VALUES('run','trigger',1,'FAILED',1,30,?,'broker-a')", BucketAssignment.bucketFor("trigger", 64));
            jdbc.update("INSERT INTO ast_jobs(id,run_id,status) VALUES('job','run','FAILED')");
            jdbc.update("INSERT INTO ast_tasks(id,job_id,status,created_at_ms,finished_at_ms,execution_id,current_attempt_no,updated_at_ms,version,last_fencing_token,worker_id) VALUES('task','job','DEAD',10,30,?,1,30,0,8,'worker')", UUID.randomUUID().toString());
            jdbc.update("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,finished_at_ms,created_at_ms,updated_at_ms,fencing_token,lease_expire_at_ms) VALUES('attempt','task',1,'worker','LOST',10,30,10,30,7,100)");
        }

        private long count(String sql, Object... args) {
            return jdbc.queryForObject(sql, Long.class, args);
        }

        private long now() {
            return jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED)", Long.class);
        }

        private String index(String name) {
            return jdbc.queryForObject("SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=? AND table_name='ast_buckets' AND index_name=?", String.class, this.name, name);
        }

        private void assertRejected(String reason) {
            var buckets = jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id");
            var brokers = jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id");
            var tasks = jdbc.queryForList("SELECT * FROM ast_tasks ORDER BY id");
            var attempts = jdbc.queryForList("SELECT * FROM ast_task_attempts ORDER BY id");
            assertThrows(FlywayException.class, () -> latest().migrate(), reason);
            assertEquals(0, count("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=? AND table_name='ast_buckets' AND column_name='epoch'", name), reason);
            assertEquals(buckets, jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"), reason);
            assertEquals(brokers, jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id"), reason);
            assertEquals(tasks, jdbc.queryForList("SELECT * FROM ast_tasks ORDER BY id"), reason);
            assertEquals(attempts, jdbc.queryForList("SELECT * FROM ast_task_attempts ORDER BY id"), reason);
        }

        @Override
        public void close() {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
