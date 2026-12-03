package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;

import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** P4-M6 missing faults: selective datasource partition, owned server outage, and HA restart. */
class BrokerHaFaultE2ETest {
    @Test
    void selectiveBrokerDatabasePartitionExpiresThenTakesOverWithoutRevivingOldSession() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(6),
                ClusterFixture.DatabaseOptions.environment(Set.of("A")));
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerHaFaultE2ETest.selectiveBrokerDatabasePartitionExpiresThenTakesOverWithoutRevivingOldSession", "broker-db-partition")) {
            auditAuthority(f);
            Map<String, Object> jointConfig = new LinkedHashMap<>(retryGate("datasource-partition"));
            jointConfig.put("parameters", Map.of("gate", "datasource-partition", "gateByAttempt", true,
                    "ignoreInterrupt", false));
            String trigger = f.triggerOwned("A", jointConfig);
            String run = f.fire(trigger);
            TaskData original = running(f, run);
            BucketData before = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            String captured = f.control(f.a, Map.of("command", "capture-ack", "taskId", original.getId()))
                    .path("key").asText();
            metrics.bucket(before).execution(run, true, null);
            Map<String, Object> fault = beginFault();
            metrics.fault(() -> f.databaseProxies.get("A").block());
            endFault(fault);
            BucketData lastGrant = f.buckets.getBucket(before.getId());
            f.evidence("m6 datasource partition injected", Map.of("faultObservation", fault, "oldGrant", lastGrant));
            assertTrue(f.a.process.isAlive(), "Only Broker A's datasource transport is partitioned");
            assertEquals(1, f.jdbc.queryForObject("SELECT 1", Integer.class));
            assertEquals(200, f.request(f.b, "GET", "/health", null).statusCode());
            String proxyUrl = f.brokerDatabaseUrls.get("A");
            assertThrows(java.sql.SQLException.class, () -> DriverManager.getConnection(proxyUrl, f.user, f.password));
            f.await(() -> {
                if (dbNow(f) >= lastGrant.getLeaseExpireAt().toEpochMilli()) {
                    return true;
                }
                assertEquals("A", f.buckets.getBucket(before.getId()).getOwnerBrokerId(),
                        "Selective database loss cannot bypass the persisted Bucket deadline");
                assertEquals(1, attempts(f, original).size(), "Transport loss must not immediately retry");
                return false;
            }, Duration.ofSeconds(20), "Persisted old Bucket lease must expire");
            awaitForeign(f, before);
            assertJointAttemptFencing(f, metrics, original, run);
            f.release("datasource-partition:2");
            RunData completed = waitSuccess(f, run);
            assertRecovered(f, original, completed);
            Map<String, Object> restored = beginFault();
            f.databaseProxies.get("A").resume();
            try (var connection = DriverManager.getConnection(proxyUrl, f.user, f.password);
                 var statement = connection.createStatement();
                 var result = statement.executeQuery("SELECT 1")) {
                assertTrue(result.next());
                assertEquals(1, result.getInt(1), "Restored Broker datasource transport must really pass SQL");
            }
            endFault(restored);
            f.await(() -> f.request(f.a, "GET", "/health", null).statusCode() == 503,
                    "Restored TCP cannot revive the invalid identity Session");
            String history = history(f, run, original.getId());
            JsonNode rejectedScope = awaitCapturedReply(f, f.a, captured);
            assertBrokerFenced(rejectedScope);
            metrics.rejected("captured-old-scope", rejectedScope);
            assertTrue(Set.of(409, 503).contains(f.request(f.a, "POST", "/triggers/" + trigger + "/fire", null).statusCode()));
            assertStaleAttempt(f, original, completed.getBrokerId());
            assertEquals(history, history(f, run, original.getId()));
            assertMappings(f);
            f.evidence("m6 selective Broker datasource partition", evidence(f, run, fault, restored, lastGrant));
            metrics.success();
        }
    }

    @Test
    void ownedMysqlOutageRetainsHistoryAndRecoversOnlyThroughExplicitNewBrokerSessions() throws Exception {
        try (OwnedMysqlServer mysql = new OwnedMysqlServer();
             ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(6),
                     new ClusterFixture.DatabaseOptions(mysql.url(), "root", "", Set.of()));
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerHaFaultE2ETest.ownedMysqlOutageRetainsHistoryAndRecoversOnlyThroughExplicitNewBrokerSessions", "mysql-outage")) {
            auditAuthority(f);
            String finishedRun = f.fire(f.triggerOwned("A", Map.of()));
            waitSuccess(f, finishedRun);
            TaskData finishedTask = task(f.store.getRun(finishedRun));
            String finishedHistory = history(f, finishedRun, finishedTask.getId());
            String trigger = f.triggerOwned("A", retryGate("mysql-outage"));
            String run = f.fire(trigger);
            TaskData original = running(f, run);
            BucketData oldGrant = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            String captured = f.control(f.a, Map.of("command", "capture-ack", "taskId", original.getId()))
                    .path("key").asText();
            metrics.bucket(oldGrant).execution(run, true, null);
            Map<String, Object> fault = beginFault();
            long mysqlPid = mysql.pid();
            metrics.fault(() -> mysql.stop());
            endFault(fault);
            f.evidence("m6 owned MySQL stopped", Map.of("faultObservation", fault, "oldGrant", oldGrant,
                    "ownedDirectory", mysql.directory.toString(), "lifecycle", mysql.lifecycle));
            assertFalse(mysql.isAlive());
            assertFalse(ProcessHandle.of(mysqlPid).map(ProcessHandle::isAlive).orElse(false));
            assertTrue(f.a.process.isAlive() && f.b.process.isAlive());
            assertThrows(java.sql.SQLException.class, () -> DriverManager.getConnection(mysql.url(), "root", ""));
            f.await(() -> f.request(f.a, "GET", "/health", null).statusCode() == 503
                            && f.request(f.b, "GET", "/health", null).statusCode() == 503,
                    "Both old Sessions must permanently lose their identity lock during the real server outage");
            Map<String, Object> restored = beginFault();
            mysql.start();
            endFault(restored);
            assertNotEquals(mysqlPid, mysql.pid());
            assertEquals(1, attempts(f, original).size(), "No unavailable-database path may allocate an Attempt");
            assertEquals(original.getExecutionId(), task(f.store.getRun(run)).getExecutionId());
            assertTrue(Set.of("RUNNING", "UNKNOWN").contains(task(f.store.getRun(run)).getStatus()),
                    "Unavailable database is not evidence of a guessed terminal outcome");
            assertEquals(finishedHistory, history(f, finishedRun, finishedTask.getId()));
            assertEquals(503, f.request(f.a, "GET", "/health", null).statusCode());
            assertEquals(503, f.request(f.b, "GET", "/health", null).statusCode());
            JsonNode rejectedScope = awaitCapturedReply(f, f.a, captured);
            assertBrokerFenced(rejectedScope);
            metrics.rejected("old-session-after-SQL-return", rejectedScope);
            String oldA = memberInstance(f, "A");
            String oldB = memberInstance(f, "B");
            ClusterFixture.Child previousA = f.a;
            ClusterFixture.Child previousB = f.b;
            kill(previousA);
            kill(previousB);
            f.restartBroker(previousA);
            f.restartBroker(previousB);
            f.registered();
            assertNotEquals(oldA, memberInstance(f, "A"));
            assertNotEquals(oldB, memberInstance(f, "B"));
            RunData completed = waitSuccess(f, run);
            assertRecovered(f, original, completed);
            String currentHistory = history(f, run, original.getId());
            JsonNode rejectedOldScope = applyScope(f, f.a, original.getId(), oldGrant);
            assertBrokerFenced(rejectedOldScope);
            metrics.rejected("old-scope-new-session", rejectedOldScope);
            assertStaleAttempt(f, original, completed.getBrokerId());
            assertEquals(currentHistory, history(f, run, original.getId()));
            assertEquals(finishedHistory, history(f, finishedRun, finishedTask.getId()));
            f.await(() -> validMappings(f) == 64, Duration.ofSeconds(45), "All retained mappings must recover through new Sessions");
            assertMappings(f);
            Map<String, Object> details = evidence(f, run, fault, restored, oldGrant);
            details.put("ownedMysqlDirectory", mysql.directory.toString());
            details.put("ownedMysqlLifecycle", mysql.lifecycle);
            details.put("terminalHistoryPreserved", finishedRun);
            f.evidence("m6 owned MySQL process outage", details);
            metrics.success();
        }
    }

    @Test
    void stableIdRestartAfterForeignTakeoverDoesNotFailBackAndRejectsOldScope() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2, Duration.ofSeconds(6),
                ClusterFixture.DatabaseOptions.environment(Set.of()));
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerHaFaultE2ETest.stableIdRestartAfterForeignTakeoverDoesNotFailBackAndRejectsOldScope", "restart")) {
            auditAuthority(f);
            String trigger = f.triggerOwned("A", retryGate("ha-stable-restart"));
            String run = f.fire(trigger);
            TaskData original = running(f, run);
            BucketData before = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            String oldInstance = memberInstance(f, "A");
            List<BucketData> originalBuckets = f.buckets.buckets().stream()
                    .filter(bucket -> "A".equals(bucket.getOwnerBrokerId())).toList();
            ClusterFixture.Child previous = f.a;
            metrics.bucket(before).execution(run, true, null);
            Map<String, Object> fault = beginFault();
            metrics.fault(() -> kill(previous));
            endFault(fault);
            f.evidence("m6 HA original Broker stopped", Map.of("faultObservation", fault, "oldGrant", before));
            awaitForeign(f, before);
            f.await(() -> originalBuckets.stream().allMatch(old -> {
                BucketData current = f.buckets.getBucket(old.getId());
                return "B".equals(current.getOwnerBrokerId()) && "ACTIVE".equals(current.getState());
            }), Duration.ofSeconds(45), "Every former A Bucket must be legitimately taken by B before restarting A");
            RunData completed = waitSuccess(f, run);
            assertRecovered(f, original, completed);
            List<Map<String, Object>> ownership = ownership(f);
            String stableHistory = history(f, run, original.getId());
            Map<String, Object> restored = beginFault();
            f.restartBroker(previous);
            f.registered();
            endFault(restored);
            assertNotEquals(previous.process.pid(), f.a.process.pid());
            assertNotEquals(oldInstance, memberInstance(f, "A"));
            assertEquals(200, f.request(f.a, "GET", "/health", null).statusCode());
            JsonNode rejectedScope = applyScope(f, f.a, original.getId(), before);
            assertBrokerFenced(rejectedScope);
            metrics.rejected("old-scope-new-A", rejectedScope);
            JsonNode rejectedForeignScope = applyScope(f, f.b, original.getId(), before);
            assertBrokerFenced(rejectedForeignScope);
            metrics.rejected("old-scope-current-B", rejectedForeignScope);
            assertEquals(409, f.request(f.a, "POST", "/triggers/" + trigger + "/fire", null).statusCode());
            assertStaleAttempt(f, original, "B");
            String accepted = f.fire(trigger);
            f.release("ha-stable-restart");
            waitSuccess(f, accepted);
            long until = dbNow(f) + 11000;
            f.await(() -> {
                assertEquals(ownership, ownership(f), "Healthy foreign grants must not be reclaimed by stable ID restart");
                assertEquals(stableHistory, history(f, run, original.getId()));
                return dbNow(f) >= until;
            }, Duration.ofSeconds(20), "No failback across more than one Bucket lease");
            assertMappings(f);
            Map<String, Object> details = evidence(f, run, fault, restored, before);
            details.put("newInstance", memberInstance(f, "A"));
            details.put("oldInstance", oldInstance);
            details.put("currentScopeAcceptedRun", accepted);
            f.evidence("m6 stable ID restart after foreign takeover", details);
            metrics.success();
        }
    }

    private static Map<String, Object> retryGate(String gate) {
        return Map.of("timeoutMillis", 90000, "dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                "retry", Map.of("maxRetry", 2, "retryIntervalMillis", 1000),
                "parameters", Map.of("gate", gate, "gateAttempt", 1, "ignoreInterrupt", false));
    }

    private static void assertJointAttemptFencing(ClusterFixture f, BrokerHaMetrics metrics,
                                                  TaskData original, String run) throws Exception {
        f.await(() -> {
            TaskData current = task(f.store.getRun(run));
            return current.getCurrentAttemptNo() == 2 && "RUNNING".equals(current.getStatus());
        }, "The recovered Attempt must be actively RUNNING before probing its identity boundary");
        TaskData current = task(f.store.getRun(run));
        String owner = f.store.getRun(run).getBrokerId();
        int expectedCalls = original.getWorkerId().equals(current.getWorkerId()) ? 2 : 1;
        f.await(() -> f.calls(f.worker(current.getWorkerId()), current.getId()) >= expectedCalls,
                "The current Handler must actually observe Attempt2");
        List<TaskAttempt> history = attempts(f, original);
        assertEquals("LOST", history.get(0).getStatus().name());
        assertEquals("RUNNING", history.get(1).getStatus().name());
        assertTrue(history.get(1).getLeaseExpireAt().toEpochMilli() > dbNow(f));
        assertEquals(original.getExecutionId(), current.getExecutionId());
        assertTrue(current.getLastFencingToken() > original.getLastFencingToken());
        String before = businessState(f, run, original.getId());
        Map<String, Object> renew = new LinkedHashMap<>();
        renew.put("command", "renew");
        renew.put("taskId", current.getId());
        renew.put("jobId", current.getJobId());
        renew.put("executionId", current.getExecutionId());
        renew.put("attemptNo", 2);
        renew.put("fencingToken", Long.toString(original.getLastFencingToken()));
        renew.put("renewSeq", history.get(1).getLeaseRenewSeq() + 1);
        renew.put("rpcPort", f.workerPort(current.getWorkerId(), owner));
        JsonNode wrongTokenRenewal = f.control(f.worker(current.getWorkerId()), renew);
        assertStale(wrongTokenRenewal);
        metrics.rejected("current-attempt-old-token-renewal", wrongTokenRenewal);
        JsonNode wrongTokenSuccess = f.control(f.worker(current.getWorkerId()), Map.of("command", "fenced-report",
                "type", "TASK_SUCCESS", "taskId", current.getId(), "attemptNo", 2,
                "fencingToken", Long.toString(original.getLastFencingToken()),
                "rpcPort", f.workerPort(current.getWorkerId(), owner)));
        assertStale(wrongTokenSuccess);
        metrics.rejected("current-attempt-old-token-success", wrongTokenSuccess);
        renew.put("attemptNo", 1);
        renew.put("renewSeq", history.get(0).getLeaseRenewSeq() + 1);
        renew.put("rpcPort", f.workerPort(original.getWorkerId(), owner));
        JsonNode oldAttemptRenewal = f.control(f.worker(original.getWorkerId()), renew);
        assertStale(oldAttemptRenewal);
        metrics.rejected("old-attempt-renewal", oldAttemptRenewal);
        JsonNode oldAttemptSuccess = f.control(f.worker(original.getWorkerId()), Map.of("command", "fenced-report",
                "type", "TASK_SUCCESS", "taskId", original.getId(), "attemptNo", 1,
                "fencingToken", Long.toString(original.getLastFencingToken()),
                "rpcPort", f.workerPort(original.getWorkerId(), owner)));
        assertStale(oldAttemptSuccess);
        metrics.rejected("old-attempt-success", oldAttemptSuccess);
        assertEquals(before, businessState(f, run, original.getId()),
                "Stale identity must not change any business state; only independent valid renewal metadata is excluded");
        TaskAttempt stillRunning = attempts(f, original).get(1);
        assertEquals("RUNNING", stillRunning.getStatus().name());
        assertTrue(stillRunning.getLeaseExpireAt().toEpochMilli() > dbNow(f), "No expiry can substitute for the token probe");
        f.evidence("joint Broker grant and live Attempt2 token identity isolation", Map.of("oldAttempt", original,
                "currentAttempt", stillRunning, "wrongTokenRenewal", wrongTokenRenewal,
                "wrongTokenSuccess", wrongTokenSuccess, "oldAttemptRenewal", oldAttemptRenewal,
                "oldAttemptSuccess", oldAttemptSuccess));
    }

    private static void assertStale(JsonNode response) {
        assertEquals("REJECTED", response.path("disposition").asText(), response.toString());
        assertEquals("STALE_ATTEMPT", response.path("rejectionCode").asText(), response.toString());
    }

    private static String businessState(ClusterFixture f, String run, String task) {
        return Json.write(Map.of("run", f.jdbc.queryForMap("SELECT id,status,broker_id,owner_epoch,finished_at_ms FROM ast_runs WHERE id=?", run),
                "jobs", f.jdbc.queryForList("SELECT * FROM ast_jobs WHERE run_id=? ORDER BY id", run),
                "task", f.jdbc.queryForMap("SELECT id,job_id,status,execution_id,current_attempt_no,last_fencing_token,worker_id,result,retry_count FROM ast_tasks WHERE id=?", task),
                "attempts", f.jdbc.queryForList("SELECT id,task_id,attempt_no,worker_id,status,fencing_token,authorizing_bucket_epoch,dispatched_at_ms,finished_at_ms,result FROM ast_task_attempts WHERE task_id=? ORDER BY attempt_no", task)));
    }

    private static RunData waitSuccess(ClusterFixture f, String run) throws Exception {
        f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Run must recover to SUCCESS: " + run);
        RunData result = f.store.getRun(run);
        assertEquals("SUCCESS", f.json(f.broker(result.getBrokerId()), "GET", "/runs/" + run, null)
                .path("status").asText());
        f.assertProcessResult(task(result));
        return result;
    }

    private static TaskData running(ClusterFixture f, String run) throws Exception {
        f.await(() -> "RUNNING".equals(task(f.store.getRun(run)).getStatus()), "Real Worker Attempt must start");
        TaskData task = task(f.store.getRun(run));
        f.await(() -> f.calls(f.worker(task.getWorkerId()), task.getId()) == 1, "Real Handler must enter");
        return task;
    }

    private static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private static List<TaskAttempt> attempts(ClusterFixture f, TaskData task) {
        return new TaskAttemptRepository(f.jdbc.getDataSource()).listByTask(task.getId());
    }

    private static void assertRecovered(ClusterFixture f, TaskData original, RunData completed) {
        TaskData current = task(completed);
        assertEquals("SUCCESS", completed.getStatus());
        assertEquals("SUCCESS", completed.getJobs().get(0).getStatus());
        assertEquals("SUCCESS", current.getStatus());
        assertEquals(original.getId(), current.getId());
        assertEquals(original.getExecutionId(), current.getExecutionId());
        assertEquals(2, current.getCurrentAttemptNo());
        List<TaskAttempt> history = attempts(f, current);
        assertEquals(2, history.size());
        assertEquals("LOST", history.get(0).getStatus().name());
        assertEquals("SUCCESS", history.get(1).getStatus().name());
        assertEquals(original.getLastFencingToken(), history.get(0).getFencingToken().longValue());
        assertTrue(history.get(1).getFencingToken() > history.get(0).getFencingToken());
        assertFalse(history.get(1).getDispatchedTime().isBefore(history.get(0).getLeaseExpireAt()),
                "The original persisted Execution deadline remains a retry gate");
        f.assertProcessResult(current);
    }

    private static void awaitForeign(ClusterFixture f, BucketData before) throws Exception {
        f.await(() -> {
            BucketData current = f.buckets.getBucket(before.getId());
            return "B".equals(current.getOwnerBrokerId()) && "ACTIVE".equals(current.getState())
                    && current.getEpoch() == before.getEpoch() + 1;
        }, Duration.ofSeconds(45), "Expired source must be recovered and activated by the foreign Broker");
    }

    private static JsonNode applyScope(ClusterFixture f, ClusterFixture.Child child, String task, BucketData grant)
            throws Exception {
        return f.control(child, Map.of("command", "apply-scope", "taskId", task,
                "brokerId", grant.getOwnerBrokerId(), "instanceId", grant.getOwnerInstanceId(), "epoch", grant.getEpoch()));
    }

    private static JsonNode awaitCapturedReply(ClusterFixture f, ClusterFixture.Child broker, String key) throws Exception {
        java.util.concurrent.atomic.AtomicReference<JsonNode> reply = new java.util.concurrent.atomic.AtomicReference<>();
        f.await(() -> {
            try {
                reply.set(f.control(broker, Map.of("command", "apply", "key", key)));
                return true;
            } catch (AssertionError unavailable) {
                if (unavailable.getMessage() != null
                        && unavailable.getMessage().contains("CannotCreateTransactionException")) {
                    return false;
                }
                throw unavailable;
            } catch (java.net.SocketTimeoutException unavailable) {
                return false;
            }
        }, Duration.ofSeconds(45), "Restored Broker pool must execute the captured operation and return its fencing rejection");
        return reply.get();
    }

    private static void assertBrokerFenced(JsonNode result) {
        assertEquals("REJECTED", result.path("disposition").asText());
        assertEquals("BROKER_FENCED", result.path("rejectionCode").asText());
    }

    private static void assertStaleAttempt(ClusterFixture f, TaskData original, String owner) throws Exception {
        JsonNode ack = f.control(f.worker(original.getWorkerId()), Map.of("command", "fenced-report",
                "type", "TASK_SUCCESS", "taskId", original.getId(), "attemptNo", original.getCurrentAttemptNo(),
                "fencingToken", Long.toString(original.getLastFencingToken()),
                "rpcPort", f.workerPort(original.getWorkerId(), owner)));
        assertEquals("REJECTED", ack.path("disposition").asText());
        assertEquals("STALE_ATTEMPT", ack.path("rejectionCode").asText());
    }

    private static String history(ClusterFixture f, String run, String task) {
        return Json.write(Map.of("run", f.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run),
                "jobs", f.jdbc.queryForList("SELECT * FROM ast_jobs WHERE run_id=? ORDER BY id", run),
                "task", f.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", task),
                "attempts", f.jdbc.queryForList("SELECT * FROM ast_task_attempts WHERE task_id=? ORDER BY attempt_no", task)));
    }

    private static List<Map<String, Object>> ownership(ClusterFixture f) {
        return f.jdbc.queryForList("SELECT id,owner_broker_id,owner_instance_id,epoch,state FROM ast_buckets ORDER BY id");
    }

    private static String memberInstance(ClusterFixture f, String id) {
        return f.jdbc.queryForObject("SELECT instance_id FROM ast_brokers WHERE id=?", String.class, id);
    }

    private static int validMappings(ClusterFixture f) {
        return f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets b JOIN ast_brokers m "
                + "ON m.id=b.owner_broker_id AND m.instance_id=b.owner_instance_id "
                + "WHERE b.state='ACTIVE' AND m.status='ONLINE' AND b.lease_expire_at_ms>"
                + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Integer.class);
    }

    private static void assertMappings(ClusterFixture f) throws Exception {
        f.await(() -> validMappings(f) == 64, Duration.ofSeconds(45),
                "Bounded failover scanning must eventually restore all 64 current ACTIVE grants");
        assertEquals(64, f.buckets.buckets().size());
        assertEquals(64, f.buckets.buckets().stream().map(BucketData::getId).distinct().count());
        assertEquals(64, validMappings(f));
        assertEquals(0, f.jdbc.queryForObject("SELECT COUNT(*) FROM (SELECT occurrence_id FROM ast_runs "
                + "WHERE occurrence_id IS NOT NULL GROUP BY occurrence_id HAVING COUNT(*)>1) duplicates", Integer.class));
    }

    private static void auditAuthority(ClusterFixture f) {
        f.auditBucketActivations();
        f.jdbc.execute("CREATE TABLE test_m6_gap_bucket_events (id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                + "bucket_id INT,old_owner VARCHAR(128),new_owner VARCHAR(128),old_instance VARCHAR(64),"
                + "new_instance VARCHAR(64),old_epoch BIGINT,new_epoch BIGINT,old_state VARCHAR(32),"
                + "new_state VARCHAR(32),old_expire_at_ms BIGINT,new_expire_at_ms BIGINT,statement_at_ms BIGINT) ENGINE=InnoDB");
        f.jdbc.execute("CREATE TRIGGER test_m6_gap_bucket_event AFTER UPDATE ON ast_buckets FOR EACH ROW "
                + "INSERT INTO test_m6_gap_bucket_events(bucket_id,old_owner,new_owner,old_instance,new_instance,"
                + "old_epoch,new_epoch,old_state,new_state,old_expire_at_ms,new_expire_at_ms,statement_at_ms) "
                + "SELECT NEW.id,OLD.owner_broker_id,NEW.owner_broker_id,OLD.owner_instance_id,NEW.owner_instance_id,"
                + "OLD.epoch,NEW.epoch,OLD.state,NEW.state,OLD.lease_expire_at_ms,NEW.lease_expire_at_ms,"
                + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) WHERE "
                + "NOT (OLD.owner_broker_id<=>NEW.owner_broker_id) OR NOT (OLD.owner_instance_id<=>NEW.owner_instance_id) "
                + "OR OLD.epoch<>NEW.epoch OR OLD.state<>NEW.state");
    }

    private static Map<String, Object> beginFault() {
        Map<String, Object> interval = new LinkedHashMap<>();
        interval.put("beginNanos", System.nanoTime());
        interval.put("beginUtc", Instant.now().toString());
        return interval;
    }

    private static void endFault(Map<String, Object> interval) {
        interval.put("endNanos", System.nanoTime());
        interval.put("endUtc", Instant.now().toString());
    }

    private static Map<String, Object> evidence(ClusterFixture f, String run, Map<String, Object> fault,
                                               Map<String, Object> restored, BucketData oldGrant) {
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("faultObservation", fault);
        details.put("restorationObservation", restored);
        details.put("lastObservedOldGrant", oldGrant);
        details.put("databaseNowMs", dbNow(f));
        details.put("buckets", f.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
        details.put("authorityStatementTimes", f.jdbc.queryForList("SELECT * FROM test_m6_gap_bucket_events ORDER BY id"));
        details.put("databaseTimeSemantics", "Authoritative statement times, visible only after commit; not exact COMMIT times");
        details.put("activationStatementTimes", f.jdbc.queryForList("SELECT * FROM test_bucket_activations ORDER BY bucket_id,epoch"));
        details.put("run", f.store.getRun(run));
        details.put("attempts", attempts(f, task(f.store.getRun(run))));
        details.put("members", f.jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id"));
        return details;
    }

    private static long dbNow(ClusterFixture f) {
        return f.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
    }

    private static void kill(ClusterFixture.Child child) throws Exception {
        child.process.destroyForcibly();
        assertTrue(child.process.waitFor(10, TimeUnit.SECONDS), child.logs());
    }
}
