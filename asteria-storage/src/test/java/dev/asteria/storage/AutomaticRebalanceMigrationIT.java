package dev.asteria.storage;

import java.util.List;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class AutomaticRebalanceMigrationIT {
    @Test
    void freshInstallCreatesSingletonControlAndUniqueActiveIntent() {
        try (FailoverTestSchema schema = assertDoesNotThrow(() -> new FailoverTestSchema("19"))) {
            assertEquals(1, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_control WHERE id=1 AND coordination_epoch=0", Integer.class));
            assertEquals(1, schema.jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='ast_rebalance_intents' AND index_name='uq_rebalance_active_bucket'", Integer.class));
            new JdbcBucketStore(schema.source).initialize(64, List.of("a", "b"));
            insertIntent(schema, "first", "QUEUED", 1);
            assertThrows(org.springframework.dao.DuplicateKeyException.class, () -> insertIntent(schema, "second", "READY", 2));
            schema.jdbc.update("UPDATE ast_rebalance_intents SET status='CANCELLED' WHERE id='first'");
            insertIntent(schema, "second", "FAILED", 2);
            insertIntent(schema, "third", "QUEUED", 3);
            assertEquals(3, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_intents WHERE bucket_id=0", Integer.class));
            assertThrows(org.springframework.dao.DuplicateKeyException.class, () -> insertIntent(schema, "duplicate-period", "FAILED", 1));
        }
    }

    private void insertIntent(FailoverTestSchema schema, String id, String status, long sourceEpoch) {
        schema.jdbc.update("""
                INSERT INTO ast_rebalance_intents(id,plan_generation,layout_key,bucket_id,source_broker_id,source_instance_id,
                    source_epoch,target_broker_id,target_instance_id,status,created_at_ms,updated_at_ms)
                VALUES(?,1,?,0,'a',?,?, 'b',?,?,1,1)
                """, id, "a".repeat(64), "00000000-0000-0000-0000-000000000001", sourceEpoch,
                "00000000-0000-0000-0000-000000000002", status);
    }

    @Test
    void upgradePreservesActiveUnknownAndAllOwnershipFacts() {
        for (String state : List.of("RUNNING", "UNKNOWN")) {
            try (FailoverTestSchema schema = new FailoverTestSchema("18")) {
                new JdbcBucketStore(schema.source).initialize(64, List.of("a", "b"));
                schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
                schema.terminalHistory();
                schema.jdbc.update("UPDATE ast_runs SET status=?,finished_at_ms=NULL", state);
                schema.jdbc.update("UPDATE ast_jobs SET status=?", state);
                schema.jdbc.update("UPDATE ast_tasks SET status=?,finished_at_ms=NULL,last_fencing_token=7", state);
                schema.jdbc.update("UPDATE ast_task_attempts SET status=?,finished_at_ms=NULL", state);
                var buckets = schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id");
                var attempts = schema.jdbc.queryForList("SELECT * FROM ast_task_attempts");
                assertDoesNotThrow(() -> schema.migrate("19"));
                assertEquals(buckets, schema.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
                assertEquals(attempts, schema.jdbc.queryForList("SELECT * FROM ast_task_attempts"));
            }
        }
    }

    @Test
    void rejectsDamagedHistoryAndRunningIdentityBeforeDdl() {
        try (FailoverTestSchema schema = new FailoverTestSchema("18")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
            schema.terminalHistory();
            schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=2");
            assertThrows(RuntimeException.class, () -> schema.migrate("19"));
            assertNoDdl(schema);
        }
        try (FailoverTestSchema schema = new FailoverTestSchema("18")) {
            new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
            try (BrokerIdentityLock identity = new BrokerIdentityLock(schema.source, "a")) {
                assertThrows(RuntimeException.class, () -> schema.migrate("19"));
                assertNoDdl(schema);
                assertTrue(identity.isValid());
            }
        }
    }

    private void assertNoDdl(FailoverTestSchema schema) {
        assertEquals(0, schema.jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='ast_rebalance_control'", Integer.class));
        assertEquals(0, schema.jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ast_brokers' AND column_name='rebalance_ready'", Integer.class));
    }

    @Test
    void preservesClaimedOccurrenceWithRecordedProvenance() {
        try (FailoverTestSchema schema = claimedOccurrence(4)) {
            var occurrence = schema.jdbc.queryForList("SELECT * FROM ast_occurrences");
            assertDoesNotThrow(() -> schema.migrate("19"));
            assertEquals(occurrence, schema.jdbc.queryForList("SELECT * FROM ast_occurrences"));
        }
    }

    @Test
    void rejectsClaimEpochBeyondBucketGrantBeforeDdl() {
        try (FailoverTestSchema schema = claimedOccurrence(5)) {
            var occurrence = schema.jdbc.queryForList("SELECT * FROM ast_occurrences");
            assertThrows(RuntimeException.class, () -> schema.migrate("19"));
            assertNoDdl(schema);
            assertEquals(occurrence, schema.jdbc.queryForList("SELECT * FROM ast_occurrences"));
        }
    }

    private FailoverTestSchema claimedOccurrence(long epoch) {
        FailoverTestSchema schema = new FailoverTestSchema("18");
        new JdbcBucketStore(schema.source).initialize(64, List.of("a"));
        schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
        schema.terminalHistory();
        schema.jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,initial_delay_ms,bucket_id) "
                + "VALUES('schedule','trigger',1,'MANUAL','UTC',0,?)", BucketAssignment.bucketFor("schedule", 64));
        schema.jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id,claim_epoch) "
                + "VALUES('occurrence','schedule',1,'CLAIMED',1,?,?)", BucketAssignment.bucketFor("occurrence", 64), epoch);
        return schema;
    }
}
