package dev.asteria.storage;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BrokerFailoverMigrationIT {
    @Test
    void retainsConfiguredNonDefaultBucketCountOnUpgradeAndFreshInstall() {
        try (FailoverTestSchema schema = new FailoverTestSchema("16", 1)) {
            new JdbcBucketStore(schema.source).initialize(1, List.of("single"));
            schema.jdbc.update("UPDATE ast_buckets SET epoch=9");
            var before = schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id");
            schema.migrate("17");
            assertEquals(1, schema.jdbc.queryForObject("SELECT bucket_count FROM ast_cluster_config WHERE id=1", Integer.class));
            assertEquals(before, schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
        }
        try (FailoverTestSchema schema = new FailoverTestSchema("17", 1)) {
            assertEquals(1, schema.jdbc.queryForObject("SELECT bucket_count FROM ast_cluster_config WHERE id=1", Integer.class));
            new JdbcBucketStore(schema.source).initialize(1, List.of("single"));
            assertEquals(1, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets", Integer.class));
        }
    }

    @Test
    void freshInstallProvidesFailoverReadinessAndOrderedHealthIndex() {
        try (FailoverTestSchema schema = new FailoverTestSchema("17")) {
            assertEquals("failover_ready,status,heartbeat_at_ms,id", schema.jdbc.queryForObject(
                    "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics "
                            + "WHERE table_schema=DATABASE() AND table_name='ast_brokers' AND index_name='idx_broker_failover_health'", String.class));
            assertEquals(1, schema.jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() "
                    + "AND table_name='ast_brokers' AND column_name='failover_ready' AND is_nullable='NO' AND column_default='0'", Integer.class));
        }
    }

    @Test
    void upgradePreservesEveryOwnerGrantAndTerminalExecutionFact() {
        try (FailoverTestSchema schema = new FailoverTestSchema("16")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a", "b"));
            schema.jdbc.update("UPDATE ast_buckets SET epoch=4,owner_instance_id=?,lease_expire_at_ms=123456,updated_at_ms=1234", UUID.randomUUID().toString());
            schema.jdbc.update("INSERT INTO ast_brokers(id,http_address,status,heartbeat_at_ms,instance_id) "
                    + "VALUES('a','old-address','OFFLINE',1234,?)", UUID.randomUUID().toString());
            schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,finished_at_ms,source_epoch) "
                    + "VALUES('old-transfer',0,'b','a','COMPLETED',10,20,3)");
            schema.terminalHistory();
            var buckets = schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id");
            var runs = schema.jdbc.queryForList("SELECT * FROM ast_runs ORDER BY id");
            var attempts = schema.jdbc.queryForList("SELECT * FROM ast_task_attempts ORDER BY id");
            var transfers = schema.jdbc.queryForList("SELECT * FROM ast_bucket_transfers ORDER BY id");
            var brokers = schema.jdbc.queryForList("SELECT id,http_address,status,heartbeat_at_ms,instance_id FROM ast_brokers ORDER BY id");
            schema.migrate("17");
            assertEquals(buckets, schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
            assertEquals(runs, schema.jdbc.queryForList("SELECT * FROM ast_runs ORDER BY id"));
            assertEquals(attempts, schema.jdbc.queryForList("SELECT * FROM ast_task_attempts ORDER BY id"));
            assertEquals(transfers, schema.jdbc.queryForList("SELECT * FROM ast_bucket_transfers ORDER BY id"));
            assertEquals(brokers, schema.jdbc.queryForList("SELECT id,http_address,status,heartbeat_at_ms,instance_id FROM ast_brokers ORDER BY id"));
            assertEquals(0, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_brokers WHERE failover_ready=TRUE", Integer.class));
        }
    }

    @Test
    void rejectsUnfinishedCorruptAndAmbiguousHistoryBeforeAnyDdl() throws Exception {
        for (String corrupt : List.of("UPDATE ast_runs SET status='UNKNOWN'", "UPDATE ast_jobs SET status='RUNNING'",
                "UPDATE ast_tasks SET status='READY'", "UPDATE ast_task_attempts SET status='UNKNOWN'",
                "UPDATE ast_tasks SET current_attempt_no=2", "UPDATE ast_tasks SET execution_id='bad'",
                "UPDATE ast_tasks SET last_fencing_token=7", "UPDATE ast_jobs SET run_id='missing'",
                "DELETE FROM ast_buckets WHERE id=63", "UPDATE ast_runs SET bucket_id=(bucket_id+1)%64")) {
            try (FailoverTestSchema schema = new FailoverTestSchema("16")) {
                new JdbcBucketStore(schema.source).initialize(64, List.of("a", "b"));
                schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
                schema.terminalHistory();
                try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("SET FOREIGN_KEY_CHECKS=0");
                    statement.execute(corrupt);
                }
                var buckets = schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id");
                assertThrows(RuntimeException.class, () -> schema.migrate("17"), corrupt);
                assertNoDdl(schema);
                assertEquals(buckets, schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
            }
        }
    }

    @Test
    void rejectsRunningIdentityAndUnfinishedTransferBeforeDdl() {
        try (FailoverTestSchema schema = new FailoverTestSchema("16")) {
            JdbcBucketStore store = new JdbcBucketStore(schema.source);
            store.initialize(64, List.of("a", "b"));
            try (BrokerIdentityLock identity = new BrokerIdentityLock(schema.source, "a")) {
                assertThrows(RuntimeException.class, () -> schema.migrate("17"));
                assertNoDdl(schema);
                assertTrue(identity.isValid());
            }
        }
        try (FailoverTestSchema schema = new FailoverTestSchema("16")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a", "b"));
            schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch) "
                    + "VALUES('transfer',0,'a','b','DRAINING',1,1)");
            assertThrows(RuntimeException.class, () -> schema.migrate("17"));
            assertNoDdl(schema);
        }
    }

    @Test
    void rejectsImpossibleFutureAuthorizingEpochsBeforeDdl() {
        for (String corrupt : List.of("UPDATE ast_runs SET owner_epoch=5",
                "UPDATE ast_task_attempts SET authorizing_bucket_epoch=5",
                "UPDATE ast_runs SET owner_epoch=3")) {
            try (FailoverTestSchema schema = new FailoverTestSchema("16")) {
                new JdbcBucketStore(schema.source).initialize(64, List.of("a", "b"));
                schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
                schema.terminalHistory();
                schema.jdbc.update(corrupt);
                assertThrows(RuntimeException.class, () -> schema.migrate("17"), corrupt);
                assertNoDdl(schema);
            }
        }
    }

    private void assertNoDdl(FailoverTestSchema schema) {
        assertEquals(0, schema.jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() "
                + "AND table_name='ast_brokers' AND column_name='failover_ready'", Integer.class));
    }
}
