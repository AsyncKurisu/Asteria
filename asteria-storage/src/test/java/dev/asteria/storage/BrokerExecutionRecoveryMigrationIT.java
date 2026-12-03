package dev.asteria.storage;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BrokerExecutionRecoveryMigrationIT {
    private static final List<String> FACT_TABLES = List.of("ast_buckets", "ast_brokers", "ast_runs",
            "ast_jobs", "ast_tasks", "ast_task_attempts", "ast_bucket_transfers", "ast_cluster_config");

    @Test
    void freshInstallAddsClaimProvenanceAndOrderedRecoveryIndex() {
        try (FailoverTestSchema schema = new FailoverTestSchema("17")) {
            org.flywaydb.core.Flyway.configure().dataSource(schema.source).target("18").load().migrate();
            assertEquals(1, schema.jdbc.queryForObject("""
                    SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE()
                      AND table_name='ast_occurrences' AND column_name='claim_epoch'
                      AND data_type='bigint' AND is_nullable='YES'
                    """, Integer.class));
            assertEquals("bucket_id,status,claim_epoch,id", schema.jdbc.queryForObject("""
                    SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                    FROM information_schema.statistics WHERE table_schema=DATABASE()
                      AND table_name='ast_occurrences' AND index_name='idx_occurrence_recovery'
                    """, String.class));
        }
    }

    @Test
    void upgradePreservesTerminalAndRevokedLostHistoryAndAll64Buckets() {
        try (FailoverTestSchema schema = prepared()) {
            schema.jdbc.update("UPDATE ast_tasks SET last_fencing_token=12");
            Map<String, List<Map<String, Object>>> before = facts(schema);
            schema.migrate("18");
            assertEquals(before, facts(schema));
            assertEquals(64, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets", Integer.class));
        }
    }

    @Test
    void upgradePreservesLegacyTerminalNullEpochsAndSaturatedLostCounter() {
        try (FailoverTestSchema schema = prepared()) {
            schema.jdbc.update("UPDATE ast_task_attempts SET authorizing_bucket_epoch=NULL,fencing_token=?", Long.MAX_VALUE);
            schema.jdbc.update("UPDATE ast_tasks SET last_fencing_token=?", Long.MAX_VALUE);
            schema.jdbc.update("UPDATE ast_runs SET owner_epoch=NULL");
            Map<String, List<Map<String, Object>>> before = facts(schema);
            schema.migrate("18");
            assertEquals(before, facts(schema));
        }
    }

    @Test
    void upgradePreservesReadyTaskAfterManualRetryOfSaturatedLostAttempt() {
        try (FailoverTestSchema schema = prepared()) {
            schema.jdbc.update("UPDATE ast_task_attempts SET fencing_token=?", Long.MAX_VALUE);
            schema.jdbc.update("UPDATE ast_tasks SET status='READY',worker_id=NULL,last_fencing_token=?", Long.MAX_VALUE);
            schema.jdbc.update("UPDATE ast_runs SET status='READY',finished_at_ms=NULL");
            schema.jdbc.update("UPDATE ast_jobs SET status='READY'");
            Map<String, List<Map<String, Object>>> before = facts(schema);
            schema.migrate("18");
            assertEquals(before, facts(schema));
        }
    }

    @Test
    void freshInstallAndUpgradeRespectNonDefaultBucketCount() {
        try (FailoverTestSchema schema = new FailoverTestSchema("18", 1)) {
            new JdbcBucketStore(schema.source).initialize(1, List.of("single"));
            assertEquals(1, schema.jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets", Integer.class));
        }
        try (FailoverTestSchema schema = new FailoverTestSchema("17", 1)) {
            new JdbcBucketStore(schema.source).initialize(1, List.of("single"));
            var before = schema.jdbc.queryForList("SELECT * FROM ast_buckets");
            schema.migrate("18");
            assertEquals(before, schema.jdbc.queryForList("SELECT * FROM ast_buckets"));
            assertEquals(1, schema.jdbc.queryForObject("SELECT bucket_count FROM ast_cluster_config WHERE id=1", Integer.class));
        }
    }

    @Test
    void upgradeAllowsEveryCoherentActiveAndUnknownExecutionWithoutChangingFacts() {
        for (String status : List.of("DISPATCHING", "DISPATCHED", "RUNNING", "CANCEL_REQUESTED", "UNKNOWN")) {
            try (FailoverTestSchema schema = prepared()) {
                active(schema, status);
                Map<String, List<Map<String, Object>>> before = facts(schema);
                schema.migrate("18");
                assertEquals(before, facts(schema), status);
            }
        }
    }

    @Test
    void upgradeAllowsReadyAndRetryWaitWithNoAttemptOrTerminalPreviousAttempt() {
        for (String status : List.of("READY", "RETRY_WAIT")) {
            for (boolean previous : List.of(false, true)) {
                try (FailoverTestSchema schema = prepared()) {
                    schema.jdbc.update("UPDATE ast_runs SET status=?,finished_at_ms=NULL", status);
                    schema.jdbc.update("UPDATE ast_jobs SET status=?", status);
                    schema.jdbc.update("UPDATE ast_tasks SET status=?,finished_at_ms=NULL", status);
                    if (!previous) {
                        schema.jdbc.update("DELETE FROM ast_task_attempts");
                        schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=0,last_fencing_token=0,worker_id=NULL");
                    }
                    Map<String, List<Map<String, Object>>> before = facts(schema);
                    schema.migrate("18");
                    assertEquals(before, facts(schema));
                }
            }
        }
    }

    @Test
    void upgradePreservesCoherentPendingTransferAndRecoveringOwnership() {
        try (FailoverTestSchema schema = prepared()) {
            pendingTransfer(schema);
            schema.jdbc.update("UPDATE ast_buckets SET state='RECOVERING' WHERE id=1");
            Map<String, List<Map<String, Object>>> before = facts(schema);
            schema.migrate("18");
            assertEquals(before, facts(schema));
        }
    }

    @Test
    void rejectsIncoherentExecutionFactsBeforeDdl() throws Exception {
        for (String corrupt : List.of("UPDATE ast_tasks SET current_attempt_no=2",
                "UPDATE ast_tasks SET execution_id='bad'", "UPDATE ast_tasks SET last_fencing_token=6",
                "UPDATE ast_jobs SET run_id='missing'", "DELETE FROM ast_buckets WHERE id=63",
                "UPDATE ast_runs SET bucket_id=(bucket_id+1)%64", "UPDATE ast_runs SET owner_epoch=5",
                "UPDATE ast_task_attempts SET authorizing_bucket_epoch=5", "UPDATE ast_runs SET owner_epoch=3",
                "UPDATE ast_runs SET status='SUCCESS'", "UPDATE ast_jobs SET status='SUCCESS'",
                "UPDATE ast_tasks SET status='DEAD'", "UPDATE ast_tasks SET worker_id='different'",
                "UPDATE ast_task_attempts SET fencing_token=NULL,lease_expire_at_ms=NULL",
                "UPDATE ast_task_attempts SET authorizing_bucket_epoch=NULL", "UPDATE ast_runs SET owner_epoch=NULL",
                "UPDATE ast_tasks SET status='READY'", "UPDATE ast_runs SET status='nonsense'")) {
            try (FailoverTestSchema schema = prepared()) {
                active(schema, "RUNNING");
                try (var connection = schema.source.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("SET FOREIGN_KEY_CHECKS=0");
                    statement.execute(corrupt);
                }
                Map<String, List<Map<String, Object>>> before = facts(schema);
                assertThrows(RuntimeException.class, () -> schema.migrate("18"), corrupt);
                assertNoDdl(schema);
                assertEquals(before, facts(schema));
            }
        }
    }

    @Test
    void rejectsNoncurrentActiveAttemptAndInconsistentPendingTransfersBeforeDdl() {
        try (FailoverTestSchema schema = prepared()) {
            active(schema, "RUNNING");
            schema.jdbc.update("INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,dispatched_at_ms,"
                    + "created_at_ms,updated_at_ms,fencing_token,lease_expire_at_ms,authorizing_bucket_epoch) "
                    + "VALUES('new','task',2,'worker','RUNNING',2,2,2,9,100,4)");
            schema.jdbc.update("UPDATE ast_tasks SET current_attempt_no=2,last_fencing_token=9");
            assertThrows(RuntimeException.class, () -> schema.migrate("18"));
            assertNoDdl(schema);
        }
        for (String corrupt : List.of("UPDATE ast_bucket_transfers SET source_epoch=3",
                "UPDATE ast_bucket_transfers SET source_epoch=NULL", "UPDATE ast_bucket_transfers SET source_broker_id='b'",
                "UPDATE ast_buckets SET transfer_id=NULL WHERE id=0", "UPDATE ast_buckets SET state='ACTIVE' WHERE id=0",
                "UPDATE ast_bucket_transfers SET finished_at_ms=20")) {
            try (FailoverTestSchema schema = prepared()) {
                pendingTransfer(schema);
                schema.jdbc.update(corrupt);
                assertThrows(RuntimeException.class, () -> schema.migrate("18"), corrupt);
                assertNoDdl(schema);
            }
        }
    }

    @Test
    void rejectsUnfinishedJobWithOnlyTerminalTasksBeforeDdl() {
        try (FailoverTestSchema schema = prepared()) {
            schema.jdbc.update("UPDATE ast_runs SET status='READY',finished_at_ms=NULL");
            schema.jdbc.update("UPDATE ast_jobs SET status='READY'");
            Map<String, List<Map<String, Object>>> before = facts(schema);
            assertThrows(RuntimeException.class, () -> schema.migrate("18"));
            assertNoDdl(schema);
            assertEquals(before, facts(schema));
        }
    }

    @Test
    void rejectsUnfinishedRunWithOnlyTerminalJobsBeforeDdl() {
        try (FailoverTestSchema schema = prepared()) {
            schema.jdbc.update("UPDATE ast_runs SET status='READY',finished_at_ms=NULL");
            Map<String, List<Map<String, Object>>> before = facts(schema);
            assertThrows(RuntimeException.class, () -> schema.migrate("18"));
            assertNoDdl(schema);
            assertEquals(before, facts(schema));
        }
    }

    @Test
    void upgradePreservesWaitingWorkflowJobsWithoutTasks() {
        try (FailoverTestSchema schema = prepared()) {
            active(schema, "RUNNING");
            String executor = """
                    {"applicationName":"migration-test","executorName":"execute"}
                    """;
            String graph = """
                    {"nodes":[
                      {"nodeKey":"start","type":"START"},
                      {"nodeKey":"first","type":"EXECUTOR","executor":%s},
                      {"nodeKey":"second","type":"EXECUTOR","executor":%s},
                      {"nodeKey":"end","type":"END"}],
                     "edges":[
                      {"sourceNodeKey":"start","targetNodeKey":"first"},
                      {"sourceNodeKey":"first","targetNodeKey":"second"},
                      {"sourceNodeKey":"second","targetNodeKey":"end"}]}
                    """.formatted(executor, executor);
            schema.jdbc.update("INSERT INTO ast_workflows(id,name,published_revision,created_at_ms,updated_at_ms) "
                    + "VALUES('workflow','migration workflow',1,1,1)");
            schema.jdbc.update("INSERT INTO ast_workflow_revisions(workflow_id,revision,configuration,published_at_ms) "
                    + "VALUES('workflow',1,?,1)", graph);
            schema.jdbc.update("UPDATE ast_trigger_revisions SET configuration=?", """
                    {"targetType":"WORKFLOW","workflowId":"workflow","workflowRevision":1,
                     "schedule":{"type":"MANUAL"}}
                    """);
            schema.jdbc.update("UPDATE ast_runs SET workflow_id='workflow',workflow_revision=1");
            schema.jdbc.update("UPDATE ast_jobs SET node_key='first',node_type='EXECUTOR',configuration=?", executor);
            schema.jdbc.update("INSERT INTO ast_jobs(id,run_id,status,node_key,node_type) "
                    + "VALUES('start','run','SUCCESS','start','START'),('end','run','WAITING','end','END')");
            schema.jdbc.update("INSERT INTO ast_jobs(id,run_id,status,node_key,node_type,configuration) "
                    + "VALUES('second','run','WAITING','second','EXECUTOR',?)", executor);
            Map<String, List<Map<String, Object>>> before = facts(schema);
            schema.migrate("18");
            assertEquals(before, facts(schema));
        }
    }

    @Test
    void rejectsDivergentActiveTaskAndAttemptStatesBeforeDdl() {
        try (FailoverTestSchema schema = prepared()) {
            active(schema, "RUNNING");
            schema.jdbc.update("UPDATE ast_task_attempts SET status='DISPATCHED'");
            assertThrows(RuntimeException.class, () -> schema.migrate("18"));
            assertNoDdl(schema);
        }
    }

    @Test
    void rejectsDivergentActiveCancellationMetadataBeforeDdl() {
        for (String corrupt : List.of(
                "UPDATE ast_tasks SET cancel_requested_at_ms=10",
                "UPDATE ast_task_attempts SET cancel_requested_at_ms=10",
                "UPDATE ast_tasks SET cancel_requested_at_ms=11")) {
            try (FailoverTestSchema schema = prepared()) {
                active(schema, "CANCEL_REQUESTED");
                if (corrupt.endsWith("=11")) {
                    schema.jdbc.update("UPDATE ast_task_attempts SET cancel_requested_at_ms=10");
                }
                schema.jdbc.update(corrupt);
                Map<String, List<Map<String, Object>>> before = facts(schema);
                assertThrows(RuntimeException.class, () -> schema.migrate("18"), corrupt);
                assertNoDdl(schema);
                assertEquals(before, facts(schema));
            }
        }
    }

    @Test
    void rejectsFinishedTimestampOnActiveAttemptBeforeDdl() {
        try (FailoverTestSchema schema = prepared()) {
            active(schema, "RUNNING");
            schema.jdbc.update("UPDATE ast_task_attempts SET finished_at_ms=20");
            Map<String, List<Map<String, Object>>> before = facts(schema);
            assertThrows(RuntimeException.class, () -> schema.migrate("18"));
            assertNoDdl(schema);
            assertEquals(before, facts(schema));
        }
    }

    @Test
    void upgradePreservesMatchingCancellationMetadataOnCancelRequestedAndUnknown() {
        for (String status : List.of("CANCEL_REQUESTED", "UNKNOWN")) {
            try (FailoverTestSchema schema = prepared()) {
                active(schema, status);
                schema.jdbc.update("UPDATE ast_tasks SET cancel_requested_at_ms=10");
                schema.jdbc.update("UPDATE ast_task_attempts SET cancel_requested_at_ms=10");
                Map<String, List<Map<String, Object>>> before = facts(schema);
                schema.migrate("18");
                assertEquals(before, facts(schema), status);
            }
        }
    }

    @Test
    void rejectsClaimedOccurrenceWithUnknownProvenanceBeforeDdl() {
        try (FailoverTestSchema schema = prepared()) {
            occurrence(schema, "CLAIMED");
            assertThrows(RuntimeException.class, () -> schema.migrate("18"));
            assertNoDdl(schema);
            assertEquals("CLAIMED", schema.jdbc.queryForObject("SELECT status FROM ast_occurrences", String.class));
        }
    }

    @Test
    void rejectsEveryKnownRunningBrokerIdentityIncludingTransferTarget() {
        for (String identity : List.of("a", "b", "target-only")) {
            try (FailoverTestSchema schema = prepared()) {
                pendingTransfer(schema);
                try (BrokerIdentityLock lock = new BrokerIdentityLock(schema.source, identity)) {
                    assertThrows(RuntimeException.class, () -> schema.migrate("18"));
                    assertNoDdl(schema);
                    assertTrue(lock.isValid());
                }
            }
        }
    }

    @Test
    void constraintsRequirePositiveClaimEpochAndProvenanceForClaimedState() {
        try (FailoverTestSchema schema = prepared()) {
            occurrence(schema, "WAITING");
            schema.migrate("18");
            assertNull(schema.jdbc.queryForObject("SELECT claim_epoch FROM ast_occurrences", Long.class));
            assertThrows(RuntimeException.class, () -> schema.jdbc.update("UPDATE ast_occurrences SET status='CLAIMED'"));
            assertThrows(RuntimeException.class, () -> schema.jdbc.update("UPDATE ast_occurrences SET claim_epoch=0"));
            assertThrows(RuntimeException.class, () -> schema.jdbc.update("UPDATE ast_occurrences SET claim_epoch=-1"));
            schema.jdbc.update("UPDATE ast_occurrences SET status='CLAIMED',claim_epoch=4");
            assertEquals(4L, schema.jdbc.queryForObject("SELECT claim_epoch FROM ast_occurrences", Long.class));
        }
    }

    private FailoverTestSchema prepared() {
        FailoverTestSchema schema = new FailoverTestSchema("17");
        new JdbcBucketStore(schema.source).initialize(64, List.of("a", "b"));
        schema.jdbc.update("UPDATE ast_buckets SET epoch=4");
        schema.terminalHistory();
        return schema;
    }

    private void active(FailoverTestSchema schema, String status) {
        schema.jdbc.update("UPDATE ast_runs SET status=?,finished_at_ms=NULL", status);
        schema.jdbc.update("UPDATE ast_jobs SET status=?", status);
        schema.jdbc.update("UPDATE ast_tasks SET status=?,finished_at_ms=NULL,last_fencing_token=7", status);
        schema.jdbc.update("UPDATE ast_task_attempts SET status=?,finished_at_ms=NULL", status);
    }

    private void pendingTransfer(FailoverTestSchema schema) {
        schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,status,created_at_ms,source_epoch) "
                + "VALUES('transfer',0,'a','target-only','DRAINING',1,4)");
        schema.jdbc.update("UPDATE ast_buckets SET owner_broker_id='a',state='DRAINING',transfer_id='transfer' WHERE id=0");
    }

    private void occurrence(FailoverTestSchema schema, String status) {
        schema.jdbc.update("INSERT INTO ast_schedules(id,trigger_id,revision,type,time_zone,initial_delay_ms,bucket_id) "
                + "VALUES('schedule','trigger',1,'MANUAL','UTC',0,?)", BucketAssignment.bucketFor("schedule", 64));
        schema.jdbc.update("INSERT INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) "
                + "VALUES('occurrence','schedule',1,?,1,?)", status, BucketAssignment.bucketFor("occurrence", 64));
    }

    private Map<String, List<Map<String, Object>>> facts(FailoverTestSchema schema) {
        Map<String, List<Map<String, Object>>> result = new java.util.LinkedHashMap<>();
        for (String table : FACT_TABLES) {
            result.put(table, schema.jdbc.queryForList("SELECT * FROM " + table + " ORDER BY id"));
        }
        return result;
    }

    private void assertNoDdl(FailoverTestSchema schema) {
        assertEquals(0, schema.jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() "
                + "AND table_name='ast_occurrences' AND column_name='claim_epoch'", Integer.class));
    }
}
