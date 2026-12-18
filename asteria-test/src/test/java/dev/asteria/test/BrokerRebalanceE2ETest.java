package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.RebalancePlanner;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.RunData;
import dev.asteria.protocol.MessageType;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static dev.asteria.test.Phase1E2ETest.appoint;
import static dev.asteria.test.Phase1E2ETest.task;

/** Real MySQL/HTTP/Netty and child-JVM acceptance for automatic Bucket ownership. */
class BrokerRebalanceE2ETest {
    @Test
    void expandsFromTwoToThreeToFourWithoutRestartingWorkers() throws Exception {
        try (ClusterFixture f = ClusterFixture.expandingRebalance(new ClusterFixture.RebalanceSettings());
             AutoCloseable snapshot = () -> continuationDiagnostics(f,
                     "expandsFromTwoToThreeToFourWithoutRestartingWorkers final snapshot")) {
            Map<String, Long> workers = workerPids(f);
            configuredEndpoints(f);
            balanced(f, Map.of("A", 32L, "B", 32L));
            List<BucketData> initial = f.buckets.buckets();
            f.joinBroker("C");
            balanced(f, Map.of("A", 22L, "B", 21L, "C", 21L));
            assertMoves(f, initial, 21);
            List<BucketData> three = f.buckets.buckets();
            f.joinBroker("D");
            balanced(f, Map.of("A", 16L, "B", 16L, "C", 16L, "D", 16L));
            assertMoves(f, three, 16);
            assertEquals(workers, workerPids(f));
            configuredEndpoints(f);
            long transfers = count(f, "SELECT COUNT(*) FROM ast_bucket_transfers");
            long intents = count(f, "SELECT COUNT(*) FROM ast_rebalance_intents");
            String grants = grants(f);
            long until = now(f) + 1800;
            f.await(() -> {
                assertEquals(transfers, count(f, "SELECT COUNT(*) FROM ast_bucket_transfers"));
                assertEquals(intents, count(f, "SELECT COUNT(*) FROM ast_rebalance_intents"));
                assertEquals(grants, grants(f));
                return now(f) >= until;
            }, "Settled controller recomputations must preserve all grants and history");
            f.evidence("2->3->4 minimum-movement expansion and stable no-op", Map.of(
                    "workerPids", workers, "transfers", transfers, "intents", intents, "grants", grants));
        }
    }

    private static void configuredEndpoints(ClusterFixture f) throws Exception {
        assertEquals(List.of("A", "B"), Json.read(f.jdbc.queryForObject(
                "SELECT initial_brokers FROM ast_cluster_config WHERE id=1", String.class), List.class));
        for (ClusterFixture.Child worker : f.workers) {
            JsonNode status = f.control(worker, Map.of("command", "status"));
            Set<Integer> configured = new java.util.HashSet<>();
            status.path("sessions").forEach(session -> configured.add(session.path("configuredPort").asInt()));
            assertEquals(f.brokerIds().stream().map(id -> f.workerPort(worker.id, id)).collect(Collectors.toSet()), configured);
        }
    }

    private static Map<String, Long> workerPids(ClusterFixture f) {
        return f.workers.stream().collect(Collectors.toMap(worker -> worker.id, worker -> worker.process.pid()));
    }

    private static void balanced(ClusterFixture f, Map<String, Long> expected) throws Exception {
        try {
            f.await(() -> histogram(f).equals(expected)
                        && count(f, "SELECT COUNT(*) FROM ast_buckets b JOIN ast_brokers m ON m.id=b.owner_broker_id "
                        + "AND m.instance_id=b.owner_instance_id WHERE b.state='ACTIVE' AND m.status='ONLINE' "
                        + "AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)") == 64
                        && count(f, "SELECT COUNT(*) FROM ast_rebalance_intents WHERE active_bucket_id IS NOT NULL") == 0,
                Duration.ofSeconds(50), "Expected healthy settled layout " + expected);
        } catch (AssertionError failure) {
            diagnostics(f, "failed settled layout");
            throw failure;
        }
        configuredEndpoints(f);
        f.evidence("settled layout", Map.of("owners", histogram(f), "grants", grants(f),
                "control", f.jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1")));
    }

    private static Map<String, Long> histogram(ClusterFixture f) {
        return f.buckets.buckets().stream().collect(Collectors.groupingBy(BucketData::getOwnerBrokerId, Collectors.counting()));
    }

    private static Map<Integer, String> plan(ClusterFixture f, List<String> members) {
        Map<Integer, String> owners = new LinkedHashMap<>();
        f.buckets.buckets().forEach(bucket -> owners.put(bucket.getId(), bucket.getOwnerBrokerId()));
        return RebalancePlanner.plan(owners, members, Map.of(), Set.of());
    }

    private static void assertMoves(ClusterFixture f, List<BucketData> before, int expected) {
        int moved = 0;
        for (BucketData previous : before) {
            BucketData current = f.buckets.getBucket(previous.getId());
            boolean changed = !previous.getOwnerBrokerId().equals(current.getOwnerBrokerId());
            assertEquals(previous.getEpoch() + (changed ? 1 : 0), current.getEpoch());
            if (changed) {
                moved++;
                assertEquals(1, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers t "
                        + "JOIN ast_rebalance_intents i ON i.id=t.intent_id WHERE t.bucket_id=? "
                        + "AND t.source_epoch=? AND t.status='COMPLETED' AND t.origin='AUTO' "
                        + "AND i.status='COMPLETED' AND i.source_instance_id=? AND i.target_instance_id=?",
                        Integer.class, previous.getId(), previous.getEpoch(), previous.getOwnerInstanceId(), current.getOwnerInstanceId()));
            }
        }
        assertEquals(expected, moved);
    }

    private static String grants(ClusterFixture f) {
        return Json.write(f.jdbc.queryForList("SELECT id,owner_broker_id,owner_instance_id,epoch,state FROM ast_buckets ORDER BY id"));
    }

    private static long count(ClusterFixture f, String sql, Object... args) {
        return f.jdbc.queryForObject(sql, Long.class, args);
    }

    private static long now(ClusterFixture f) {
        return count(f, "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)");
    }

    private static void diagnostics(ClusterFixture f, String label) throws Exception {
        f.evidence(label, Map.of("grants", f.jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"),
                "members", f.jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id"),
                "control", f.jdbc.queryForList("SELECT * FROM ast_rebalance_control"),
                "intents", f.jdbc.queryForList("SELECT * FROM ast_rebalance_intents ORDER BY bucket_id"),
                "transfers", f.jdbc.queryForList("SELECT * FROM ast_bucket_transfers ORDER BY created_at_ms"), "dbNow", now(f)));
    }

    private static void continuationDiagnostics(ClusterFixture f, String label) throws Exception {
        diagnostics(f, label);
        f.evidence(label + " execution state", Map.of(
                "runs", f.jdbc.queryForList("SELECT * FROM ast_runs ORDER BY id"),
                "jobs", f.jdbc.queryForList("SELECT * FROM ast_jobs ORDER BY id"),
                "tasks", f.jdbc.queryForList("SELECT * FROM ast_tasks ORDER BY id"),
                "attempts", f.jdbc.queryForList("SELECT * FROM ast_task_attempts ORDER BY task_id,attempt_no"),
                "dbNow", now(f)));
    }

    private static void staleSourceDiagnostics(ClusterFixture f, String stage, ClusterFixture.Child source,
                                               BucketData before, String transfer) throws Exception {
        Map<String, Object> facts = new LinkedHashMap<>();
        facts.put("stage", stage);
        facts.put("schema", f.schema);
        facts.put("source", source.id);
        facts.put("sourcePid", source.process.pid());
        facts.put("bucket", before.getId());
        facts.put("oldEpoch", before.getEpoch());
        facts.put("transferId", transfer);
        facts.put("dbNow", now(f));
        facts.put("bucketRow", f.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=?", before.getId()));
        facts.put("transfer", f.jdbc.queryForList("SELECT * FROM ast_bucket_transfers WHERE id=?", transfer));
        facts.put("members", f.jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id"));
        facts.put("control", f.jdbc.queryForList("SELECT * FROM ast_rebalance_control"));
        Map<String, String> queries = new LinkedHashMap<>();
        queries.put("transactions", "SELECT t.*,p.DB,p.HOST,p.STATE,p.INFO FROM information_schema.innodb_trx t "
                + "LEFT JOIN information_schema.processlist p ON p.ID=t.trx_mysql_thread_id WHERE p.DB='" + f.schema + "'");
        queries.put("locks", "SELECT * FROM performance_schema.data_locks WHERE OBJECT_SCHEMA='" + f.schema + "' LIMIT 150");
        queries.put("waits", "SELECT w.*,r.OBJECT_NAME requesting_table,r.LOCK_DATA requesting_data,"
                + "b.OBJECT_NAME blocking_table,b.LOCK_DATA blocking_data,rt.PROCESSLIST_ID requesting_connection,"
                + "bt.PROCESSLIST_ID blocking_connection FROM performance_schema.data_lock_waits w "
                + "JOIN performance_schema.data_locks r ON r.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID "
                + "JOIN performance_schema.data_locks b ON b.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID "
                + "LEFT JOIN performance_schema.threads rt ON rt.THREAD_ID=w.REQUESTING_THREAD_ID "
                + "LEFT JOIN performance_schema.threads bt ON bt.THREAD_ID=w.BLOCKING_THREAD_ID "
                + "WHERE r.OBJECT_SCHEMA='" + f.schema + "' LIMIT 100");
        queries.put("connections", "SELECT t.PROCESSLIST_ID,t.PROCESSLIST_HOST,t.PROCESSLIST_STATE,t.PROCESSLIST_INFO,"
                + "a.ATTR_NAME,a.ATTR_VALUE FROM performance_schema.threads t "
                + "LEFT JOIN performance_schema.session_connect_attrs a ON a.PROCESSLIST_ID=t.PROCESSLIST_ID "
                + "AND a.ATTR_NAME='asteriaPid' WHERE t.PROCESSLIST_DB='" + f.schema + "'");
        for (Map.Entry<String, String> query : queries.entrySet()) {
            try {
                facts.put(query.getKey(), f.jdbc.queryForList(query.getValue()));
            } catch (Exception failure) {
                facts.put(query.getKey() + "Unavailable", failure.toString());
            }
        }
        f.evidence("stale-source diagnostic " + stage, facts);
    }

    private static void collectStaleSourceDiagnostics(ClusterFixture f, String stage, ClusterFixture.Child source,
                                                      BucketData before, String transfer, List<Throwable> failures) {
        try {
            staleSourceDiagnostics(f, stage, source, before, transfer);
        } catch (Exception | AssertionError failure) {
            failures.add(failure);
        }
    }

    /** The acquisition barrier lets existing transactions finish before the real process fault. */
    private static Map<String, Long> sourceDatabaseActivity(ClusterFixture f, ClusterFixture.Child source) {
        String pid = Long.toString(source.process.pid());
        Set<String> brokerPids = f.children.stream().filter(child -> child.http != 0)
                .map(child -> Long.toString(child.process.pid())).collect(Collectors.toSet());
        return f.jdbc.execute((ConnectionCallback<Map<String, Long>>) connection -> {
            JdbcTemplate observer = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            observer.setQueryTimeout(5);
            long observerId = observer.queryForObject("SELECT CONNECTION_ID()", Long.class);
            boolean processPrivilege = observer.queryForList("SHOW GRANTS", String.class).stream().anyMatch(grant -> {
                String normalized = grant.toUpperCase(java.util.Locale.ROOT);
                if (!normalized.contains(" ON *.* TO ")) {
                    return false;
                }
                String privileges = normalized.substring(6, normalized.indexOf(" ON "));
                return privileges.equals("ALL PRIVILEGES")
                        || java.util.Arrays.stream(privileges.split(",")).anyMatch(value -> value.trim().equals("PROCESS"));
            });
            assertTrue(processPrivilege, "The observer needs global PROCESS visibility; partial process lists cannot prove idle");
            assertEquals(1L, observer.queryForObject("SELECT @@performance_schema", Long.class));
            assertEquals(2L, observer.queryForObject("SELECT COUNT(*) FROM performance_schema.setup_consumers "
                    + "WHERE NAME IN ('global_instrumentation','thread_instrumentation') AND ENABLED='YES'", Long.class));
            String columns = "p.ID processlist_id,p.DB schema_name,p.COMMAND command,a.ATTR_VALUE pid,"
                    + "t.THREAD_ID thread_id,t.PROCESSLIST_ID thread_connection_id,"
                    + "t.PROCESSLIST_COMMAND thread_command,t.INSTRUMENTED instrumented ";
            List<Map<String, Object>> sessions = observer.queryForList("SELECT p.ID connection_id," + columns
                    + "FROM information_schema.processlist p LEFT JOIN performance_schema.session_connect_attrs a "
                    + "ON a.PROCESSLIST_ID=p.ID AND a.ATTR_NAME='asteriaPid' "
                    + "LEFT JOIN performance_schema.threads t ON t.PROCESSLIST_ID=p.ID WHERE p.DB=? OR a.ATTR_VALUE=? "
                    + "UNION SELECT a.PROCESSLIST_ID connection_id," + columns
                    + "FROM performance_schema.session_connect_attrs a LEFT JOIN information_schema.processlist p "
                    + "ON p.ID=a.PROCESSLIST_ID LEFT JOIN performance_schema.threads t ON t.PROCESSLIST_ID=a.PROCESSLIST_ID "
                    + "WHERE a.ATTR_NAME='asteriaPid' AND a.ATTR_VALUE=?", f.schema, pid, pid);
            Set<Long> sourceConnections = requireVisibleSourceConnections(sessions, brokerPids, observerId, pid);
            String connectionIds = sourceConnections.stream().map(String::valueOf).collect(Collectors.joining(","));
            String threadIds = sessions.stream().filter(row -> pid.equals(row.get("pid")))
                    .map(row -> row.get("thread_id").toString()).distinct().collect(Collectors.joining(","));
            // A known live transaction and row lock prove these views are observing InnoDB work.
            long[] probeTransactions = {0};
            long probeRecordLocks;
            connection.setAutoCommit(false);
            try {
                assertEquals(1L, observer.queryForObject("SELECT id FROM ast_cluster_config WHERE id=1 FOR SHARE", Long.class));
                try {
                    long[] nextProbe = {0};
                    f.await(() -> {
                        long current = System.nanoTime();
                        if (current < nextProbe[0]) {
                            return false;
                        }
                        // Faster reads kept MySQL's cached transaction view unchanged in the controlled probe.
                        nextProbe[0] = current + Duration.ofMillis(250).toNanos();
                        probeTransactions[0] = f.admin.queryForObject("SELECT COUNT(*) FROM information_schema.innodb_trx "
                                + "WHERE trx_mysql_thread_id=?", Long.class, observerId);
                        return probeTransactions[0] == 1;
                    },
                            Duration.ofSeconds(3), "The observer's known transaction must be visible");
                } catch (Exception failure) {
                    if (failure instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    throw new IllegalStateException("Cannot verify the transaction instrumentation", failure);
                }
                probeRecordLocks = observer.queryForObject("SELECT COUNT(*) FROM performance_schema.data_locks l "
                        + "JOIN performance_schema.threads t ON t.THREAD_ID=l.THREAD_ID WHERE t.PROCESSLIST_ID=? "
                        + "AND l.OBJECT_SCHEMA=? AND l.OBJECT_NAME='ast_cluster_config' AND l.LOCK_TYPE='RECORD' "
                        + "AND l.LOCK_STATUS='GRANTED'", Long.class, observerId, f.schema);
                assertTrue(probeRecordLocks > 0,
                        "The observer's known InnoDB row lock must be visible");
            } finally {
                connection.rollback();
                connection.setAutoCommit(true);
            }
            long commands = sessions.stream().filter(row -> pid.equals(row.get("pid")))
                    .filter(row -> !"Sleep".equals(row.get("command")) || !"Sleep".equals(row.get("thread_command"))).count();
            long transactions = observer.queryForObject("SELECT COUNT(*) FROM information_schema.innodb_trx "
                    + "WHERE trx_mysql_thread_id IN (" + connectionIds + ")", Long.class);
            long locks = observer.queryForObject("SELECT COUNT(*) FROM performance_schema.data_locks "
                    + "WHERE THREAD_ID IN (" + threadIds + ") AND OBJECT_SCHEMA=?", Long.class, f.schema);
            return Map.of("connections", (long) sourceConnections.size(), "commands", commands,
                    "transactions", transactions, "locks", locks, "visibleSessions", (long) sessions.size(),
                    "instrumentationVerified", 1L, "probeTransactions", probeTransactions[0],
                    "probeRecordLocks", probeRecordLocks);
        });
    }

    private static boolean databaseIdle(Map<String, Long> activity) {
        return activity.get("connections") > 0 && activity.get("commands") == 0
                && activity.get("transactions") == 0 && activity.get("locks") == 0;
    }

    static Set<Long> requireVisibleSourceConnections(List<Map<String, Object>> sessions, Set<String> brokerPids,
                                                     long observerId, String sourcePid) {
        Set<Long> sourceConnections = new java.util.HashSet<>();
        boolean observerVisible = false;
        for (Map<String, Object> session : sessions) {
            assertInstanceOf(Number.class, session.get("connection_id"), "Missing session identity: " + session);
            long id = ((Number) session.get("connection_id")).longValue();
            assertInstanceOf(Number.class, session.get("processlist_id"), "Missing PROCESS visibility: " + session);
            assertInstanceOf(Number.class, session.get("thread_id"), "Missing thread visibility: " + session);
            assertInstanceOf(Number.class, session.get("thread_connection_id"), "Missing thread connection: " + session);
            assertEquals(id, ((Number) session.get("processlist_id")).longValue());
            assertEquals(id, ((Number) session.get("thread_connection_id")).longValue());
            assertNotNull(session.get("command"), "Missing process command: " + session);
            assertNotNull(session.get("thread_command"), "Missing thread command: " + session);
            assertEquals("YES", session.get("instrumented"), "Missing or disabled thread instrumentation: " + session);
            if (id == observerId) {
                observerVisible = true;
                continue;
            }
            assertNotNull(session.get("pid"), "Unattributed fixture-schema session: " + session);
            assertTrue(brokerPids.contains(session.get("pid")), "Unknown fixture-schema session: " + session);
            if (sourcePid.equals(session.get("pid"))) {
                sourceConnections.add(id);
            }
        }
        assertTrue(observerVisible, "The actual observing connection must be visible");
        assertFalse(sourceConnections.isEmpty(), "At least one complete source session must be visible");
        return sourceConnections;
    }

    /** Holds only the actual coordinator check lane; membership/lease/Worker lanes stay alive. */
    private static JvmPause holdCoordinator(ClusterFixture f) throws Exception {
        String coordinator = f.jdbc.queryForObject("SELECT coordinator_broker_id FROM ast_rebalance_control WHERE id=1", String.class);
        assertNotNull(coordinator);
        JvmPause pause = JvmPause.attach(f.broker(coordinator).debugPort);
        f.pauses.add(pause);
        pause.holdMethod("dev.asteria.server.RebalanceController", "check");
        return pause;
    }

    private static Set<Integer> moving(ClusterFixture f, String source) {
        Map<Integer, String> desired = plan(f, List.of("A", "B", "C"));
        return f.buckets.buckets().stream().filter(bucket -> !bucket.getOwnerBrokerId().equals(desired.get(bucket.getId()))
                && (source == null || source.equals(bucket.getOwnerBrokerId())))
                .map(BucketData::getId).collect(Collectors.toCollection(java.util.TreeSet::new));
    }

    private static String trigger(ClusterFixture f, Set<Integer> accepted, Map<String, Object> overrides) throws Exception {
        String selected = null;
        for (int candidate = 0; candidate < 768 && selected == null; candidate++) {
            String id = f.json(f.a, "POST", "/triggers", Map.of("name", "m5-" + UUID.randomUUID())).path("id").asText();
            if (accepted.contains(f.buckets.bucketFor(id))) {
                selected = id;
            }
        }
        assertNotNull(selected, "Bounded HTTP trigger search must hit one of " + accepted);
        Map<String, Object> draft = new LinkedHashMap<>(Map.of("applicationName", "phase1-e2e",
                "executorName", "execute", "parameters", Map.of()));
        draft.putAll(overrides);
        f.json(f.a, "PUT", "/triggers/" + selected + "/draft", draft);
        int bucket = f.buckets.bucketFor(selected);
        ClusterFixture.Child owner = f.broker(f.buckets.getBucket(bucket).getOwnerBrokerId());
        assertEquals(200, f.requestWhenOwned(owner, "POST", "/triggers/" + selected + "/publish", null, bucket).statusCode());
        assertEquals(200, f.requestWhenOwned(owner, "POST", "/triggers/" + selected + "/enable", null, bucket).statusCode());
        return selected;
    }

    private static TaskData running(ClusterFixture f, String run) throws Exception {
        f.await(() -> "RUNNING".equals(task(f.store.getRun(run)).getStatus()), "Actual Worker must enter the Handler");
        TaskData task = task(f.store.getRun(run));
        f.await(() -> f.calls(f.worker(task.getWorkerId()), task.getId()) == 1, "Actual Handler call must be observable");
        return task;
    }

    private static String draining(ClusterFixture f, int bucket, String reason) throws Exception {
        try {
            f.await(() -> {
                BucketData current = f.buckets.getBucket(bucket);
                return "DRAINING".equals(current.getState()) && current.getTransferId() != null
                        && (reason == null || reason.equals(f.buckets.getTransfer(current.getTransferId()).getBlockedReason()));
            }, "Bucket " + bucket + " must drain with " + reason);
        } catch (AssertionError failure) {
            diagnostics(f, "draining barrier failed");
            throw failure;
        }
        return f.buckets.getBucket(bucket).getTransferId();
    }

    private static void completedTransfer(ClusterFixture f, String id) throws Exception {
        f.await(() -> "COMPLETED".equals(f.buckets.getTransfer(id).getStatus()), "Source must finish the exact normal handoff " + id);
    }

    private static List<TaskAttempt> attempts(ClusterFixture f, TaskData task) {
        return new TaskAttemptRepository(f.jdbc.getDataSource()).listByTask(task.getId());
    }

    private static void kill(ClusterFixture.Child child) throws Exception {
        child.process.destroyForcibly();
        assertTrue(child.process.waitFor(10, TimeUnit.SECONDS), child.logs());
    }

    @Test
    void completedBusinessWaitsForTheActualUnacknowledgedDispatchRpc() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.requestTimeoutMillis = 20000;
        settings.drainTimeoutMillis = 60000;
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String trigger;
            String run;
            TaskData task;
            BucketData before;
            FrameFaultProxy proxy;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                trigger = trigger(f, moving(f, null), Map.of("dispatch", appoint("worker-A")));
                before = f.buckets.getBucket(f.buckets.bucketFor(trigger));
                proxy = f.proxy("worker-A", before.getOwnerBrokerId());
                proxy.setDropPredicate(frame -> frame.getType() == MessageType.DISPATCH_ACK);
                run = f.fire(trigger);
                f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Independent terminal report must commit while Dispatch RPC is pending");
                task = task(f.store.getRun(run));
                assertTrue(proxy.snapshot().stream().anyMatch(frame -> frame.getType() == MessageType.DISPATCH_ACK && frame.isDropped()));
                JsonNode activity = f.control(f.broker(before.getOwnerBrokerId()), Map.of("command", "activity",
                        "workerId", task.getWorkerId(), "bucketId", before.getId()));
                assertTrue(activity.path("pendingRpc").asInt() > 0, activity.toString());
                assertFalse(activity.path("idle").asBoolean(), activity.toString());
            }
            String transfer = draining(f, before.getId(), "LOCAL_ACTIVITY");
            assertEquals(before.getOwnerBrokerId(), f.buckets.getBucket(before.getId()).getOwnerBrokerId());
            assertEquals(before.getEpoch(), f.buckets.getBucket(before.getId()).getEpoch());
            assertEquals(List.of("SUCCESS"), attempts(f, task).stream().map(attempt -> attempt.getStatus().name()).toList());
            assertEquals(0, count(f, "SELECT COUNT(*) FROM ast_tasks WHERE id=? AND status<>'SUCCESS'", task.getId()));
            f.evidence("SUCCESS plus actual pending Dispatch RPC blocks normal handoff", Map.of("run", run,
                    "task", task.getId(), "transfer", transfer, "activity", f.control(f.broker(before.getOwnerBrokerId()),
                            Map.of("command", "activity", "workerId", task.getWorkerId(), "bucketId", before.getId()))));
            completedTransfer(f, transfer);
            assertEquals("SUCCESS", f.store.getRun(run).getStatus());
            assertEquals(1, attempts(f, task).size());
            assertEquals(1, f.calls(f.worker(task.getWorkerId()), task.getId()));
            JsonNode activity = f.control(f.broker(before.getOwnerBrokerId()), Map.of("command", "activity",
                    "workerId", task.getWorkerId(), "bucketId", before.getId()));
            assertEquals(0, activity.path("pendingRpc").asInt());
            assertTrue(activity.path("idle").asBoolean());
            f.evidence("finite original Dispatch RPC timeout drains real local activity", Map.of("run", run, "transfer", transfer, "activity", activity));
        }
    }

    @Test
    void unknownExhaustsItsFiniteMigrationBudgetWhileIndependentBucketsProgress() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.executionLease = Duration.ofSeconds(90);
        settings.drainTimeoutMillis = 1200;
        settings.maxAttempts = 2;
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String run;
            TaskData task;
            BucketData before;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                String trigger = trigger(f, moving(f, null), Map.of("timeoutMillis", 5000,
                        "dispatch", appoint("worker-A"), "parameters", Map.of("gate", "m5-unknown", "ignoreInterrupt", true)));
                run = f.fire(trigger);
                running(f, run);
                try {
                    f.await(() -> "UNKNOWN".equals(f.store.getRun(run).getStatus()), "Unconfirmed actual Handler exit must become UNKNOWN");
                } catch (AssertionError failure) {
                    f.evidence("UNKNOWN barrier failed", Map.of("run", f.store.getRun(run),
                            "tasks", f.jdbc.queryForList("SELECT t.* FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id WHERE j.run_id=?", run)));
                    throw failure;
                }
                task = task(f.store.getRun(run));
                before = f.buckets.getBucket(f.buckets.bucketFor(trigger));
                assertTrue(attempts(f, task).get(0).getLeaseExpireAt().toEpochMilli() > now(f));
            }
            draining(f, before.getId(), "UNKNOWN");
            f.await(() -> count(f, "SELECT COUNT(*) FROM ast_rebalance_intents WHERE bucket_id=? AND status='FAILED' AND attempt_count=2",
                    before.getId()) == 1, "Exactly two finite per-Bucket attempts must exhaust");
            f.await(() -> count(f, "SELECT COUNT(*) FROM ast_rebalance_intents WHERE bucket_id<>? AND status='COMPLETED'", before.getId()) >= 10,
                    "UNKNOWN must not stall independent migrations");
            assertEquals(before.getOwnerBrokerId(), f.buckets.getBucket(before.getId()).getOwnerBrokerId());
            assertEquals(before.getEpoch(), f.buckets.getBucket(before.getId()).getEpoch());
            assertEquals("UNKNOWN", task(f.store.getRun(run)).getStatus());
            assertEquals(1, attempts(f, task).size());
            long until = now(f) + 1500;
            f.await(() -> {
                assertEquals(2, count(f, "SELECT COUNT(*) FROM ast_bucket_transfers WHERE bucket_id=?", before.getId()));
                return now(f) >= until;
            }, "Exhausted same-period migration must not immediately resubmit");
            diagnostics(f, "UNKNOWN finite retry exhaustion and independent progress");
            f.release("m5-unknown");
        }
    }

    @Test
    void coordinatorCrashFinishesStartedHandoffBeforeTheNextCoordinationTerm() throws Exception {
        try (ClusterFixture f = ClusterFixture.expandingRebalance(new ClusterFixture.RebalanceSettings());
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerRebalanceE2ETest.coordinatorCrashFinishesStartedHandoffBeforeTheNextCoordinationTerm", "coordinator-crash")) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String coordinator = f.jdbc.queryForObject("SELECT coordinator_broker_id FROM ast_rebalance_control WHERE id=1", String.class);
            String source = coordinator.equals("A") ? "B" : "A";
            String run;
            BucketData before;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                String trigger = trigger(f, moving(f, source), Map.of("dispatch", appoint("worker-A"),
                        "parameters", Map.of("gate", "coordinator-crash")));
                run = f.fire(trigger);
                running(f, run);
                before = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            }
            String transfer = draining(f, before.getId(), "DATABASE_ACTIVITY");
            Map<String, Object> intent = f.jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE transfer_id=?", transfer);
            Map<String, Object> control = f.jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1");
            assertNotEquals(source, control.get("coordinator_broker_id"));
            long epoch = ((Number) control.get("coordination_epoch")).longValue();
            long expires = ((Number) control.get("lease_expire_at_ms")).longValue();
            metrics.bucket(before).execution(run, false, "Normal independent handoff preserves the original successful Attempt; no retry expected").transfer(transfer).plannedHandoff();
            metrics.fault(() -> kill(f.broker(coordinator)));
            f.release("coordinator-crash");
            completedTransfer(f, transfer);
            assertEquals(epoch, count(f, "SELECT coordination_epoch FROM ast_rebalance_control WHERE id=1"));
            assertTrue(now(f) < expires, "Started source handoff must complete independently before a replacement term");
            assertEquals("SUCCESS", f.store.getRun(run).getStatus());
            f.await(() -> count(f, "SELECT coordination_epoch FROM ast_rebalance_control WHERE id=1") > epoch,
                    "Survivor must acquire a later durable coordination term after expiry");
            assertEquals(intent.get("id"), f.jdbc.queryForObject("SELECT id FROM ast_rebalance_intents WHERE transfer_id=?", String.class, transfer));
            assertEquals(intent.get("attempt_count"), f.jdbc.queryForMap("SELECT attempt_count FROM ast_rebalance_intents WHERE id=?", intent.get("id")).get("attempt_count"));
            assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_bucket_transfers WHERE intent_id=?", intent.get("id")));
            f.evidence("coordinator killed after durable start; independent source and later election", Map.of(
                    "coordinatorPid", f.broker(coordinator).process.pid(), "oldControl", control, "intent", intent,
                    "transfer", transfer, "newControl", f.jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1")));
            metrics.success();
        }
    }

    @Test
    void replacementCoordinatorContinuesUnfinishedSamePeriodIntents() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.coordinatorLeaseMillis = 3000;
        settings.drainTimeoutMillis = 60000;
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            try {
                balanced(f, Map.of("A", 32L, "B", 32L));
                String coordinator = f.jdbc.queryForObject("SELECT coordinator_broker_id FROM ast_rebalance_control WHERE id=1", String.class);
                String source = coordinator.equals("A") ? "B" : "A";
                String run;
                try (JvmPause sourceLane = JvmPause.attach(f.broker(source).debugPort)) {
                    f.pauses.add(sourceLane);
                    try (JvmPause held = holdCoordinator(f)) {
                        held.awaitHeldMethod("check", Duration.ofSeconds(5));
                        sourceLane.holdMethod("dev.asteria.server.RebalanceController", "source");
                        sourceLane.awaitHeldMethod("source", Duration.ofSeconds(5));
                        f.evidence("same-period setup acknowledged entry barriers", Map.of(
                                "coordinator", coordinator, "coordinatorPid", f.broker(coordinator).process.pid(),
                                "source", source, "sourcePid", f.broker(source).process.pid(),
                                "heldMethods", List.of("check", "source"), "dbNow", now(f)));
                        f.joinBroker("C");
                        int firstMoving = moving(f, source).stream().min(Integer::compareTo).orElseThrow();
                        String trigger = trigger(f, Set.of(firstMoving), Map.of("parameters", Map.of("gate", "m5-unfinished-plan")));
                        run = f.fire(trigger);
                        running(f, run);
                        assertNull(f.buckets.getBucket(firstMoving).getTransferId());
                        continuationDiagnostics(f, "same-period gated RUNNING before plan publication");
                    }
                    int gateBucket = f.store.getRun(run).getBucketId();
                    f.await(() -> count(f, "SELECT COUNT(*) FROM ast_rebalance_intents i JOIN ast_rebalance_control c "
                                    + "ON c.id=1 AND i.layout_key=c.layout_key WHERE i.source_broker_id=? AND i.status='READY'", source) > 0
                                    && count(f, "SELECT COUNT(*) FROM ast_rebalance_intents i JOIN ast_rebalance_control c "
                                    + "ON c.id=1 AND i.layout_key=c.layout_key WHERE i.source_broker_id=? AND i.status='QUEUED'", source) > 0,
                            "Surviving source must have a committed reservation and unfinished queued work");
                    assertEquals("RUNNING", task(f.store.getRun(run)).getStatus());
                    assertNull(f.buckets.getBucket(gateBucket).getTransferId(), "Acknowledged source entry must prevent any early handoff");
                    continuationDiagnostics(f, "same-period READY and QUEUED before coordinator death");
                    Map<String, Object> oldControl;
                    List<Map<String, Object>> queued;
                    long heartbeat;
                    try (JvmPause oldCheck = holdCoordinator(f)) {
                        oldCheck.awaitHeldMethod("check", Duration.ofSeconds(5));
                        oldControl = f.jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1");
                        assertEquals(coordinator, oldControl.get("coordinator_broker_id"));
                        kill(f.broker(coordinator));
                        heartbeat = f.jdbc.queryForObject("SELECT heartbeat_at_ms FROM ast_brokers WHERE id=?", Long.class, coordinator);
                        queued = f.jdbc.queryForList("SELECT * FROM ast_rebalance_intents WHERE source_broker_id=? AND layout_key=? AND status='QUEUED' ORDER BY bucket_id", source, oldControl.get("layout_key"));
                        assertFalse(queued.isEmpty(), "Unfinished durable intent must exist after the old process exits");
                        f.evidence("same-period queued identities captured after actual coordinator death", Map.of(
                                "deadPid", f.broker(coordinator).process.pid(), "deadAlive", f.broker(coordinator).process.isAlive(),
                                "oldControl", oldControl, "queued", queued, "deadHeartbeat", heartbeat, "dbNow", now(f)));
                    }
                    long oldEpoch = ((Number) oldControl.get("coordination_epoch")).longValue();
                    f.await(() -> count(f, "SELECT coordination_epoch FROM ast_rebalance_control WHERE id=1") > oldEpoch,
                            Duration.ofSeconds(8), "Replacement must acquire a later coordination epoch");
                    Map<String, Object> replacement = f.jdbc.queryForMap("SELECT * FROM ast_rebalance_control WHERE id=1");
                    assertEquals(oldControl.get("layout_key"), replacement.get("layout_key"));
                    assertEquals(oldControl.get("plan_generation"), replacement.get("plan_generation"));
                    assertTrue(now(f) < heartbeat + 10000, "Original membership period must still be healthy by database time");
                    assertEquals("RUNNING", task(f.store.getRun(run)).getStatus());
                    f.evidence("same-period later coordinator term before source release", Map.of(
                            "oldControl", oldControl, "replacementControl", replacement,
                            "deadHeartbeat", heartbeat, "dbNow", now(f)));
                    sourceLane.close();
                    java.util.concurrent.atomic.AtomicReference<Map<String, Object>> advanced = new java.util.concurrent.atomic.AtomicReference<>();
                    f.await(() -> {
                        if (now(f) >= heartbeat + 10000) {
                            fail("Original membership period ended before replacement advanced an old queued intent");
                        }
                        assertEquals("RUNNING", task(f.store.getRun(run)).getStatus(), "Original gated business must remain unfinished");
                        BucketData gate = f.buckets.getBucket(gateBucket);
                        if (!"DRAINING".equals(gate.getState()) || gate.getTransferId() == null
                                || !"DATABASE_ACTIVITY".equals(f.buckets.getTransfer(gate.getTransferId()).getBlockedReason())) {
                            return false;
                        }
                        for (Map<String, Object> candidate : queued) {
                            Map<String, Object> current = f.jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE id=?", candidate.get("id"));
                            if (((Number) current.get("attempt_count")).intValue() > ((Number) candidate.get("attempt_count")).intValue()
                                    && current.get("transfer_id") != null) {
                                advanced.set(current);
                                return true;
                            }
                        }
                        return false;
                    }, Duration.ofSeconds(8), "New coordinator must reserve and source must start the same unfinished intent");
                    Map<String, Object> progressed = advanced.get();
                    Map<String, Object> original = queued.stream().filter(row -> row.get("id").equals(progressed.get("id"))).findFirst().orElseThrow();
                    assertEquals(original.get("layout_key"), progressed.get("layout_key"));
                    assertEquals(original.get("plan_generation"), progressed.get("plan_generation"));
                    assertEquals(original.get("source_instance_id"), progressed.get("source_instance_id"));
                    assertEquals(original.get("source_epoch"), progressed.get("source_epoch"));
                    assertEquals(((Number) original.get("attempt_count")).intValue() + 1, ((Number) progressed.get("attempt_count")).intValue());
                    assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_bucket_transfers WHERE intent_id=?", progressed.get("id")));
                    String gatedTransfer = f.buckets.getBucket(gateBucket).getTransferId();
                    assertEquals("DRAINING", f.buckets.getTransfer(gatedTransfer).getStatus());
                    assertEquals("DATABASE_ACTIVITY", f.buckets.getTransfer(gatedTransfer).getBlockedReason());
                    assertEquals("RUNNING", task(f.store.getRun(run)).getStatus());
                    f.evidence("replacement coordinator advances queued same-period intent", Map.of(
                            "oldControl", oldControl, "replacementControl", replacement, "oldQueued", original,
                            "progressedIntent", progressed, "deadHeartbeat", heartbeat, "dbNow", now(f), "gatedTransfer", gatedTransfer));
                    f.release("m5-unfinished-plan");
                    f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Existing source business must finish");
                    completedTransfer(f, gatedTransfer);
                }
            } catch (Exception | AssertionError failure) {
                try {
                    continuationDiagnostics(f, "same-period continuation failure before fixture cleanup");
                } catch (Exception | AssertionError diagnosticFailure) {
                    failure.addSuppressed(diagnosticFailure);
                }
                throw failure;
            }
        }
    }

    @Test
    void drainingRejectsContinuousRootsAndRetainsTheWaitingOccurrence() throws Exception {
        try (ClusterFixture f = ClusterFixture.expandingRebalance(new ClusterFixture.RebalanceSettings());
             AutoCloseable snapshot = () -> continuationDiagnostics(f,
                     "drainingRejectsContinuousRootsAndRetainsTheWaitingOccurrence final snapshot")) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String scheduled = null;
            Map<String, Object> waiting = null;
            String trigger;
            String run;
            BucketData before;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                Set<Integer> moving = moving(f, null);
                for (int candidate = 0; candidate < 24 && waiting == null; candidate++) {
                    String id = f.trigger(Map.of("schedule", Map.of("type", "FIXED_DELAY", "intervalMillis", 600000)));
                    f.await(() -> count(f, "SELECT COUNT(*) FROM ast_runs WHERE trigger_id=? AND status='SUCCESS' AND schedule_feedback_consumed=TRUE", id) == 1,
                            "First fixed-delay Run and feedback must finish");
                    List<Map<String, Object>> rows = f.jdbc.queryForList("SELECT o.id,o.bucket_id,o.fire_time_ms,o.status FROM ast_occurrences o JOIN ast_schedules s ON s.id=o.schedule_id WHERE s.trigger_id=? AND o.status='WAITING'", id);
                    assertEquals(1, rows.size());
                    if (moving.contains(((Number) rows.get(0).get("bucket_id")).intValue())) {
                        scheduled = id;
                        waiting = rows.get(0);
                    } else {
                        f.disable(id);
                    }
                }
                assertNotNull(waiting, "Bounded actual fixed-delay occurrences must select a future moved Bucket");
                int bucket = ((Number) waiting.get("bucket_id")).intValue();
                trigger = trigger(f, Set.of(bucket), Map.of("dispatch", appoint("worker-A"), "parameters", Map.of("gate", "continuous-roots")));
                run = f.fire(trigger);
                running(f, run);
                before = f.buckets.getBucket(bucket);
            }
            String transfer = draining(f, before.getId(), "DATABASE_ACTIVITY");
            int rejected = 0;
            long until = now(f) + 800;
            do {
                BucketData prior = f.buckets.getBucket(before.getId());
                var response = f.request(f.broker(before.getOwnerBrokerId()), "POST", "/triggers/" + trigger + "/fire", null);
                BucketData after = f.buckets.getBucket(before.getId());
                assertEquals("DRAINING", prior.getState());
                assertEquals("DRAINING", after.getState());
                assertEquals(prior.getEpoch(), after.getEpoch());
                assertEquals(409, response.statusCode(), response.body());
                rejected++;
            } while (rejected < 8 || now(f) < until);
            assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?", trigger));
            assertEquals(waiting, f.jdbc.queryForMap("SELECT id,bucket_id,fire_time_ms,status FROM ast_occurrences WHERE id=?", waiting.get("id")));
            f.release("continuous-roots");
            completedTransfer(f, transfer);
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Pre-existing root must finish normally");
            String accepted = f.fire(trigger);
            f.await(() -> "SUCCESS".equals(f.store.getRun(accepted).getStatus()), "Target must admit a new root after its local grant is visible");
            assertEquals(waiting, f.jdbc.queryForMap("SELECT id,bucket_id,fire_time_ms,status FROM ast_occurrences WHERE id=?", waiting.get("id")));
            f.disable(scheduled);
            f.evidence("DRAINING rejects continuous roots, preserves WAITING and later target admission", Map.of(
                    "trigger", trigger, "existingRun", run, "targetRun", accepted, "rejected", rejected, "waiting", waiting, "transfer", transfer));
        }
    }

    @Test
    void broadcastDagAndPersistedRetryFinishBeforeTheirNormalHandoffs() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.drainTimeoutMillis = 60000;
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String broadcast;
            String dag;
            String retry;
            List<TaskData> targets;
            TaskData waiting;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                Set<Integer> moving = moving(f, null);
                broadcast = f.fire(trigger(f, moving, Map.of("executionMode", "BROADCAST",
                        "parameters", Map.of("gate", "broadcast-drain", "gateWorker", "worker-A"))));
                f.await(() -> f.store.getRun(broadcast).getJobs().get(0).getTasks().stream().filter(target -> "SUCCESS".equals(target.getStatus())).count() == 2,
                        "Two original Broadcast targets must finish before draining");
                targets = f.store.getRun(broadcast).getJobs().get(0).getTasks();
                String workflow = f.json(f.a, "POST", "/workflows", Map.of("name", "m5-diamond")).path("id").asText();
                List<Map<String, Object>> nodes = new ArrayList<>();
                nodes.add(Map.of("nodeKey", "start", "type", "START"));
                for (String node : List.of("left", "right", "merge")) {
                    nodes.add(Map.of("nodeKey", node, "type", "EXECUTOR", "executor", Map.of(
                            "applicationName", "phase1-e2e", "executorName", "execute", "dispatch", appoint(node.equals("left") ? "worker-B" : "worker-C"),
                            "parameters", node.equals("left") ? Map.of("gate", "dag-drain") : Map.of())));
                }
                nodes.add(Map.of("nodeKey", "end", "type", "END"));
                List<Map<String, String>> edges = List.of(edge("start", "left"), edge("start", "right"), edge("left", "merge"), edge("right", "merge"), edge("merge", "end"));
                f.json(f.a, "PUT", "/workflows/" + workflow + "/draft", Map.of("nodes", nodes, "edges", edges));
                f.json(f.a, "POST", "/workflows/" + workflow + "/publish", null);
                dag = f.fire(trigger(f, moving, Map.of("targetType", "WORKFLOW", "workflowId", workflow, "workflowRevision", 1)));
                f.await(() -> f.store.getRun(dag).getJobs().stream().anyMatch(job -> "right".equals(job.getNodeKey()) && "SUCCESS".equals(job.getStatus())),
                        "Right DAG predecessor must finish while left remains gated");
                retry = f.fire(trigger(f, moving, Map.of("dispatch", appoint("worker-C"), "parameters", Map.of("failFirst", 1),
                        "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 18000), "timeoutMillis", 60000)));
                f.await(() -> "RETRY_WAIT".equals(task(f.store.getRun(retry)).getStatus()), "Original retry due time must persist before draining");
                waiting = task(f.store.getRun(retry));
            }
            Map<String, String> transfers = new LinkedHashMap<>();
            for (String run : List.of(broadcast, dag, retry)) {
                transfers.put(run, draining(f, f.store.getRun(run).getBucketId(), "DATABASE_ACTIVITY"));
            }
            TaskData stillWaiting = task(f.store.getRun(retry));
            assertEquals(waiting.getExecutionId(), stillWaiting.getExecutionId());
            assertEquals(waiting.getNextRetryAt(), stillWaiting.getNextRetryAt());
            assertEquals(1, stillWaiting.getCurrentAttemptNo());
            assertTrue(waiting.getNextRetryAt().toEpochMilli() > now(f));
            TaskData right = f.store.getRun(dag).getJobs().stream().filter(job -> "right".equals(job.getNodeKey())).findFirst().orElseThrow().getTasks().get(0);
            f.control(f.worker(right.getWorkerId()), Map.of("command", "duplicate", "taskId", right.getId(), "rpcPort", f.workerPort(right.getWorkerId(), f.store.getRun(dag).getBrokerId())));
            f.release("broadcast-drain");
            f.release("dag-drain");
            for (String run : transfers.keySet()) {
                f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Existing aggregate work must finish under its draining source");
                completedTransfer(f, transfers.get(run));
            }
            List<TaskData> finished = f.store.getRun(broadcast).getJobs().get(0).getTasks();
            assertEquals(targets.stream().map(TaskData::getId).sorted().toList(), finished.stream().map(TaskData::getId).sorted().toList());
            for (TaskData target : finished) {
                assertEquals(1, attempts(f, target).size());
                assertEquals(1, f.calls(f.worker(target.getWorkerId()), target.getId()));
                assertEquals(targets.stream().filter(previous -> previous.getId().equals(target.getId())).findFirst().orElseThrow().getTargetWorkerId(), target.getTargetWorkerId());
            }
            TaskData retried = task(f.store.getRun(retry));
            assertEquals(waiting.getExecutionId(), retried.getExecutionId());
            assertEquals(waiting.getTimeoutAt(), retried.getTimeoutAt());
            assertEquals(List.of("FAILED", "SUCCESS"), attempts(f, retried).stream().map(attempt -> attempt.getStatus().name()).toList());
            assertFalse(attempts(f, retried).get(1).getDispatchedTime().isBefore(waiting.getNextRetryAt()));
            var merges = f.store.getRun(dag).getJobs().stream().filter(job -> "merge".equals(job.getNodeKey())).toList();
            assertEquals(1, merges.size());
            assertEquals(1, merges.get(0).getTasks().size());
            TaskData merged = merges.get(0).getTasks().get(0);
            assertEquals(1, attempts(f, merged).size());
            assertEquals(1, f.calls(f.worker(merged.getWorkerId()), merged.getId()));
            f.evidence("healthy Broadcast DAG retry drain preserves logical identities and due time", Map.of("transfers", transfers,
                    "broadcastTasks", finished.stream().map(TaskData::getId).toList(), "mergeTask", merged.getId(), "retryDue", waiting.getNextRetryAt()));
        }
    }

    private static Map<String, String> edge(String source, String target) {
        return Map.of("sourceNodeKey", source, "targetNodeKey", target);
    }

    @Test
    void sourceCrashDuringAutomaticDrainUsesFailoverRecovery() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.executionLease = Duration.ofSeconds(15);
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String run;
            TaskData original;
            BucketData before;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                String trigger = trigger(f, moving(f, null), Map.of("parameters",
                        Map.of("gate", "m5-source-crash", "ignoreInterrupt", true)));
                run = f.fire(trigger);
                original = running(f, run);
                before = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            }
            String transfer = draining(f, before.getId(), "DATABASE_ACTIVITY");
            String intent = f.jdbc.queryForObject("SELECT id FROM ast_rebalance_intents WHERE transfer_id=?", String.class, transfer);
            BucketData leased = f.buckets.getBucket(before.getId());
            List<TaskAttempt> beforeCrash = attempts(f, original);
            assertEquals(1, beforeCrash.size());
            assertEquals(1, beforeCrash.get(0).getAttemptNo());
            assertNull(beforeCrash.get(0).getResult());
            kill(f.broker(before.getOwnerBrokerId()));
            List<TaskAttempt> atDeath = attempts(f, original);
            assertEquals(1, atDeath.size());
            TaskAttempt originalGrant = atDeath.get(0);
            assertEquals(beforeCrash.get(0).getId(), originalGrant.getId());
            assertEquals(beforeCrash.get(0).getFencingToken(), originalGrant.getFencingToken());
            assertEquals(beforeCrash.get(0).getAuthorizingBucketEpoch(), originalGrant.getAuthorizingBucketEpoch());
            f.await(() -> {
                if (now(f) >= leased.getLeaseExpireAt().toEpochMilli()) {
                    return true;
                }
                BucketData stillOwned = f.buckets.getBucket(before.getId());
                assertEquals(before.getOwnerBrokerId(), stillOwned.getOwnerBrokerId());
                assertEquals(before.getEpoch(), stillOwned.getEpoch());
                return false;
            }, Duration.ofSeconds(20), "Old source database lease must expire");
            f.await(() -> {
                BucketData current = f.buckets.getBucket(before.getId());
                return !before.getOwnerBrokerId().equals(current.getOwnerBrokerId())
                        && "ACTIVE".equals(current.getState());
            }, Duration.ofSeconds(45), "Existing failover must recover the crashed source bucket");
            BucketData recovered = f.buckets.getBucket(before.getId());
            assertTrue(recovered.getEpoch() > before.getEpoch());
            assertEquals("ABORTED_FAILOVER", f.buckets.getTransfer(transfer).getStatus());
            assertTrue(count(f, "SELECT finished_at_ms FROM ast_bucket_transfers WHERE id=?", transfer)
                    >= leased.getLeaseExpireAt().toEpochMilli(), "Failover claim cannot precede the observed source lease deadline");
            assertEquals("ABORTED_FAILOVER", f.jdbc.queryForObject(
                    "SELECT status FROM ast_rebalance_intents WHERE id=?", String.class, intent));
            f.await(() -> {
                RunData adopted = f.store.getRun(run);
                BucketData owner = f.buckets.getBucket(before.getId());
                return "ACTIVE".equals(owner.getState()) && owner.getOwnerBrokerId().equals(adopted.getBrokerId())
                        && Long.valueOf(owner.getEpoch()).equals(adopted.getOwnerEpoch());
            }, Duration.ofSeconds(30), "Run must be adopted by the active new Bucket owner and epoch");
            f.await(() -> "DEAD".equals(task(f.store.getRun(run)).getStatus()), Duration.ofSeconds(35),
                    "Expired foreign no-retry execution must reach DEAD");
            RunData adopted = f.store.getRun(run);
            BucketData finalOwner = f.buckets.getBucket(before.getId());
            TaskData current = task(adopted);
            List<TaskAttempt> history = attempts(f, current);
            assertEquals(finalOwner.getOwnerBrokerId(), adopted.getBrokerId());
            assertEquals(Long.valueOf(finalOwner.getEpoch()), adopted.getOwnerEpoch());
            assertEquals(original.getId(), current.getId());
            assertEquals(original.getExecutionId(), current.getExecutionId());
            assertEquals(1, current.getCurrentAttemptNo());
            assertEquals(0, current.getRetryCount());
            assertNull(current.getResult());
            assertEquals(1, history.size());
            TaskAttempt lost = history.get(0);
            assertEquals(originalGrant.getId(), lost.getId());
            assertEquals(originalGrant.getAttemptNo(), lost.getAttemptNo());
            assertEquals(originalGrant.getWorkerId(), lost.getWorkerId());
            assertEquals(originalGrant.getFencingToken(), lost.getFencingToken());
            assertEquals(originalGrant.getAuthorizingBucketEpoch(), lost.getAuthorizingBucketEpoch());
            assertEquals(originalGrant.getResult(), lost.getResult());
            assertEquals("LOST", lost.getStatus().name());
            assertFalse(lost.getFinishedTime().isBefore(originalGrant.getLeaseExpireAt()));
            f.release("m5-source-crash");
            f.evidence("source crash uses expiry failover and recovers the foreign execution", Map.of(
                    "run", run, "transfer", transfer, "intent", intent, "oldGrant", leased,
                    "recoveredGrant", recovered, "originalAttempt", originalGrant, "attempts", history,
                    "adoptedBroker", adopted.getBrokerId(), "adoptedEpoch", adopted.getOwnerEpoch()));
        }
    }

    @Test
    void retirementPersistsAcrossRestartAndCallerStopsAfterDrained() throws Exception {
        try (ClusterFixture f = ClusterFixture.expandingRebalance(new ClusterFixture.RebalanceSettings())) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String coordinator = f.jdbc.queryForObject("SELECT coordinator_broker_id FROM ast_rebalance_control WHERE id=1", String.class);
            String retiring = coordinator.equals("A") ? "B" : "A";
            String trigger;
            String originalInstance;
            Object requestedAt;
            long firstPid;
            try (JvmPause held = holdCoordinator(f)) {
                Set<Integer> owned = f.buckets.buckets().stream().filter(bucket -> retiring.equals(bucket.getOwnerBrokerId()))
                        .map(BucketData::getId).collect(Collectors.toSet());
                trigger = trigger(f, owned, Map.of());
                originalInstance = f.jdbc.queryForObject("SELECT instance_id FROM ast_brokers WHERE id=?", String.class, retiring);
                firstPid = f.broker(retiring).process.pid();
                assertEquals(409, f.request(f.broker(coordinator), "POST", "/brokers/" + retiring + "/drain", null).statusCode());
                assertEquals(202, f.request(f.broker(retiring), "POST", "/brokers/" + retiring + "/drain", null).statusCode());
                requestedAt = f.jdbc.queryForObject("SELECT drain_requested_at_ms FROM ast_brokers WHERE id=?", Long.class, retiring);
                assertEquals(202, f.request(f.broker(retiring), "POST", "/brokers/" + retiring + "/drain", null).statusCode());
                assertEquals(requestedAt, f.jdbc.queryForObject("SELECT drain_requested_at_ms FROM ast_brokers WHERE id=?", Long.class, retiring));
                assertEquals(409, f.request(f.broker(retiring), "POST", "/triggers/" + trigger + "/fire", null).statusCode());
                assertTrue(f.broker(retiring).process.isAlive());
                f.broker(retiring).close();
                f.joinBroker(retiring);
                assertNotEquals(firstPid, f.broker(retiring).process.pid());
                assertNotEquals(originalInstance, f.jdbc.queryForObject("SELECT instance_id FROM ast_brokers WHERE id=?", String.class, retiring));
                assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_brokers WHERE id=? AND status='ONLINE' AND drain_requested=TRUE AND rebalance_ready=FALSE AND drain_requested_at_ms=?", retiring, requestedAt));
                assertEquals(409, f.request(f.broker(retiring), "POST", "/triggers/" + trigger + "/fire", null).statusCode());
            }
            f.await(() -> {
                JsonNode members = Json.read(f.request(f.broker(retiring), "GET", "/brokers", null).body(), JsonNode.class);
                for (JsonNode member : members) {
                    if (retiring.equals(member.path("id").asText())) {
                        return "DRAINED".equals(member.path("retirementStatus").asText())
                                && member.path("remainingBuckets").asInt() == 0 && member.path("localIdle").asBoolean();
                    }
                }
                return false;
            }, Duration.ofSeconds(100), "Retiring live Broker must drain every bucket and local activity");
            assertTrue(f.broker(retiring).process.isAlive(), "Retirement must not stop the process itself");
            long restartedPid = f.broker(retiring).process.pid();
            f.broker(retiring).close();
            assertFalse(f.broker(retiring).process.isAlive());
            f.evidence("persistent retirement drains before caller-controlled stop", Map.of("broker", retiring,
                    "firstPid", firstPid, "restartedPid", restartedPid, "requestedAt", requestedAt, "trigger", trigger));
        }
    }

    @Test
    void targetRestartCannotConsumeOldTargetSession() throws Exception {
        try (ClusterFixture f = ClusterFixture.expandingRebalance(new ClusterFixture.RebalanceSettings());
             AutoCloseable snapshot = () -> continuationDiagnostics(f,
                     "targetRestartCannotConsumeOldTargetSession final snapshot")) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String run;
            BucketData before;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                String trigger = trigger(f, moving(f, null), Map.of("parameters", Map.of("gate", "m5-target-crash")));
                run = f.fire(trigger);
                running(f, run);
                before = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            }
            String transfer = draining(f, before.getId(), "DATABASE_ACTIVITY");
            Map<String, Object> intent = f.jdbc.queryForMap("SELECT * FROM ast_rebalance_intents WHERE transfer_id=?", transfer);
            assertEquals("C", intent.get("target_broker_id"));
            String oldTargetInstance = (String) intent.get("target_instance_id");
            kill(f.c);
            f.await(() -> !"DRAINING".equals(f.buckets.getTransfer(transfer).getStatus()),
                    Duration.ofSeconds(30), "Source must safely cancel the obsolete target's transfer");
            assertEquals("CANCELLED", f.buckets.getTransfer(transfer).getStatus());
            BucketData afterCancel = f.buckets.getBucket(before.getId());
            assertEquals(before.getOwnerBrokerId(), afterCancel.getOwnerBrokerId());
            assertEquals(before.getEpoch(), afterCancel.getEpoch());
            f.release("m5-target-crash");
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Existing source work completes after target loss");
            f.joinBroker("C");
            String newInstance = f.jdbc.queryForObject("SELECT instance_id FROM ast_brokers WHERE id='C'", String.class);
            assertNotEquals(oldTargetInstance, newInstance);
            f.evidence("target restart before balanced-layout await", Map.of("oldIntent", intent,
                    "newInstance", newInstance, "cancelledTransfer", transfer,
                    "grant", f.buckets.getBucket(before.getId())));
            // A broker-id histogram can include both the dead and the restarted C.
            // Require 64 current, live grants and no pending intent before asserting convergence.
            balanced(f, Map.of("A", 22L, "B", 21L, "C", 21L));
            assertEquals("CANCELLED", f.buckets.getTransfer(transfer).getStatus());
            assertEquals(0, count(f, "SELECT COUNT(*) FROM ast_buckets WHERE owner_broker_id='C' AND owner_instance_id=?", oldTargetInstance));
            assertEquals(0, count(f, "SELECT COUNT(*) FROM ast_bucket_transfers WHERE id=? AND status='COMPLETED'", transfer));
            f.evidence("target restart rejects obsolete target session", Map.of("oldIntent", intent,
                    "newInstance", newInstance, "cancelledTransfer", transfer, "grant", f.buckets.getBucket(before.getId())));
        }
    }

    @Test
    void manualPriorityAndGlobalSlotsRemainVisibleAcrossProcesses() throws Exception {
        try (ClusterFixture f = ClusterFixture.expandingRebalance(new ClusterFixture.RebalanceSettings());
             JvmPause sourceA = JvmPause.attach(f.a.debugPort);
             JvmPause sourceB = JvmPause.attach(f.b.debugPort)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            sourceA.holdMethod("dev.asteria.server.RebalanceController", "source");
            sourceB.holdMethod("dev.asteria.server.RebalanceController", "source");
            f.joinBroker("C");
            f.await(() -> count(f, "SELECT COUNT(*) FROM ast_rebalance_intents WHERE status='READY'") >= 1,
                    "Coordinator must commit a real unstarted automatic reservation");
            Map<String, Object> automatic = f.jdbc.queryForList("SELECT * FROM ast_rebalance_intents WHERE status='READY' ORDER BY bucket_id LIMIT 1").get(0);
            int bucket = ((Number) automatic.get("bucket_id")).intValue();
            String source = (String) automatic.get("source_broker_id");
            var manual = f.request(f.broker(source), "POST", "/bucket-transfers", Map.of("bucketId", bucket, "targetBrokerId", "C"));
            assertEquals(202, manual.statusCode(), manual.body());
            String transfer = Json.read(manual.body(), JsonNode.class).path("id").asText();
            assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_rebalance_intents WHERE id=? AND status='CANCELLED' AND blocked_reason='MANUAL_PRIORITY'", automatic.get("id")));
            assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_bucket_transfers WHERE id=? AND origin='MANUAL' AND status='DRAINING'", transfer));
            assertEquals(409, f.request(f.broker(source), "POST", "/bucket-transfers", Map.of("bucketId", bucket, "targetBrokerId", "C")).statusCode());
            List<Integer> candidates = f.buckets.buckets().stream().filter(value -> !"C".equals(value.getOwnerBrokerId())
                    && "ACTIVE".equals(value.getState()) && value.getId() != bucket).map(BucketData::getId).limit(4).toList();
            assertEquals(4, candidates.size());
            for (int i = 0; i < 3; i++) {
                int next = candidates.get(i);
                String owner = f.buckets.getBucket(next).getOwnerBrokerId();
                var response = f.request(f.broker(owner), "POST", "/bucket-transfers", Map.of("bucketId", next, "targetBrokerId", "C"));
                assertEquals(202, response.statusCode(), response.body());
            }
            assertEquals(4, count(f, "SELECT COUNT(*) FROM ast_bucket_transfers WHERE status='DRAINING'"));
            int overflow = candidates.get(3);
            String owner = f.buckets.getBucket(overflow).getOwnerBrokerId();
            assertEquals(409, f.request(f.broker(owner), "POST", "/bucket-transfers", Map.of("bucketId", overflow, "targetBrokerId", "C")).statusCode());
            var cancelled = f.request(f.broker(source), "POST", "/bucket-transfers/" + transfer + "/cancel", null);
            assertEquals(200, cancelled.statusCode(), cancelled.body());
            assertEquals("CANCELLED", f.buckets.getTransfer(transfer).getStatus());
            long until = now(f) + 1200;
            f.await(() -> {
                assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_rebalance_intents WHERE layout_key=? AND bucket_id=?", automatic.get("layout_key"), bucket));
                return now(f) >= until;
            }, "Same-plan manual tombstone must not be resubmitted");
            f.evidence("manual priority and full global draining capacity", Map.of("automatic", automatic,
                    "manualTransfer", transfer, "otherBuckets", candidates, "overflow", overflow));
        }
    }

    @Test
    void retirementCancelKeepsCommittedHandoffsAndCancelsBlockedTransfer() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.drainTimeoutMillis = 60000;
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String coordinator = f.jdbc.queryForObject("SELECT coordinator_broker_id FROM ast_rebalance_control WHERE id=1", String.class);
            String retiring = coordinator.equals("A") ? "B" : "A";
            String run;
            int bucket;
            try (JvmPause held = holdCoordinator(f)) {
                Set<Integer> owned = f.buckets.buckets().stream().filter(value -> retiring.equals(value.getOwnerBrokerId()))
                        .map(BucketData::getId).collect(Collectors.toSet());
                String trigger = trigger(f, owned, Map.of("parameters", Map.of("gate", "m5-retire-cancel")));
                run = f.fire(trigger);
                running(f, run);
                bucket = f.store.getRun(run).getBucketId();
                assertEquals(202, f.request(f.broker(retiring), "POST", "/brokers/" + retiring + "/drain", null).statusCode());
            }
            String blocked = draining(f, bucket, "DATABASE_ACTIVITY");
            f.await(() -> count(f, "SELECT COUNT(*) FROM ast_bucket_transfers WHERE source_broker_id=? AND origin='AUTO' AND status='COMPLETED'", retiring) > 0,
                    "At least one other retirement handoff must commit before cancellation");
            try (JvmPause held = holdCoordinator(f)) {
                int completedBucket = f.jdbc.queryForObject("SELECT bucket_id FROM ast_bucket_transfers WHERE source_broker_id=? AND origin='AUTO' AND status='COMPLETED' ORDER BY finished_at_ms LIMIT 1", Integer.class, retiring);
                BucketData committed = f.buckets.getBucket(completedBucket);
                assertEquals(202, f.request(f.broker(retiring), "POST", "/brokers/" + retiring + "/drain/cancel", null).statusCode());
                BucketData after = f.buckets.getBucket(completedBucket);
                assertEquals(committed.getOwnerBrokerId(), after.getOwnerBrokerId());
                assertEquals(committed.getEpoch(), after.getEpoch());
                assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_brokers WHERE id=? AND drain_requested=FALSE AND rebalance_ready=TRUE", retiring));
                f.evidence("retirement cancellation retains committed grant before replanning", Map.of(
                        "committedGrant", committed, "blockedTransfer", blocked, "run", run));
            }
            f.await(() -> "CANCELLED".equals(f.buckets.getTransfer(blocked).getStatus()),
                    "Replanning must cause source to safely cancel the still-blocked retirement handoff");
            f.release("m5-retire-cancel");
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Existing work finishes after retirement cancellation");
            f.evidence("retirement cancel safely cancels blocked transfer", Map.of("blockedTransfer", blocked, "run", run));
        }
    }

    @Test
    void staleSourceScopeIsRejectedAfterAutomaticDrainFailover() throws Exception {
        try (ClusterFixture f = ClusterFixture.expandingRebalance(new ClusterFixture.RebalanceSettings());
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerRebalanceE2ETest.staleSourceScopeIsRejectedAfterAutomaticDrainFailover", "pause-long", "automatic-rebalance-failover")) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String run;
            TaskData original;
            BucketData before;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                String trigger = trigger(f, moving(f, null), Map.of("parameters", Map.of("gate", "m5-stale-scope", "ignoreInterrupt", true)));
                run = f.fire(trigger);
                original = running(f, run);
                before = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            }
            ClusterFixture.Child source = f.broker(before.getOwnerBrokerId());
            JsonNode captured = f.control(source, Map.of("command", "capture-ack", "taskId", original.getId()));
            String transfer = draining(f, before.getId(), "DATABASE_ACTIVITY");
            List<Throwable> diagnosticFailures = new ArrayList<>();
            collectStaleSourceDiagnostics(f, "before-pause", source, before, transfer, diagnosticFailures);
            try (JvmPause pause = JvmPause.attach(source.debugPort)) {
                pause.holdMethod("com.zaxxer.hikari.HikariDataSource", "getConnection");
                pause.awaitHeldMethod("getConnection", Duration.ofSeconds(10));
                f.await(() -> databaseIdle(sourceDatabaseActivity(f, source)), Duration.ofSeconds(10),
                        "Source database transactions must drain behind the connection acquisition barrier");
                f.evidence("stale-source before suspension database quiescence", sourceDatabaseActivity(f, source));
                metrics.bucket(f.buckets.getBucket(before.getId())).execution(run, false,
                        "The no-retry execution is adopted and its original Attempt becomes LOST/DEAD; no redispatch expected").transfer(transfer);
                metrics.fault(pause::suspend);
                Map<String, Long> suspendedActivity = sourceDatabaseActivity(f, source);
                f.evidence("stale-source suspended database quiescence", suspendedActivity);
                assertTrue(databaseIdle(suspendedActivity), "Suspended source must hold no database transactions/locks: "
                        + suspendedActivity);
                metrics.fact("verifiedSourceQuiescenceWhileSuspended", suspendedActivity);
                metrics.fact("pauseBoundary", "Hikari entry barrier, PROCESS/P_S attribution and positive transaction/record-lock probes; foreign ACTIVE required within 45 seconds while source remains suspended");
                long[] nextSnapshot = {0};
                try {
                    f.await(() -> {
                        if (System.nanoTime() >= nextSnapshot[0]) {
                            collectStaleSourceDiagnostics(f, "paused", source, before, transfer, diagnosticFailures);
                            nextSnapshot[0] = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                        }
                        BucketData current = f.buckets.getBucket(before.getId());
                        return !before.getOwnerBrokerId().equals(current.getOwnerBrokerId()) && "ACTIVE".equals(current.getState());
                    }, Duration.ofSeconds(45), "Other Brokers must claim and recover expired draining source");
                } catch (AssertionError failure) {
                    collectStaleSourceDiagnostics(f, "failed-before-resume", source, before, transfer, diagnosticFailures);
                    try {
                        pause.close();
                    } catch (RuntimeException resumeFailure) {
                        diagnosticFailures.add(resumeFailure);
                    }
                    collectStaleSourceDiagnostics(f, "failed-after-resume", source, before, transfer, diagnosticFailures);
                    diagnosticFailures.forEach(failure::addSuppressed);
                    throw failure;
                }
                BucketData recovered = f.buckets.getBucket(before.getId());
                assertTrue(recovered.getEpoch() > before.getEpoch());
                assertEquals("ABORTED_FAILOVER", f.buckets.getTransfer(transfer).getStatus());
                collectStaleSourceDiagnostics(f, "foreign-active-before-resume", source, before, transfer, diagnosticFailures);
                pause.close();
                JsonNode reply = f.control(source, Map.of("command", "apply", "key", captured.path("key").asText()));
                assertEquals("REJECTED", reply.path("disposition").asText());
                assertEquals("BROKER_FENCED", reply.path("rejectionCode").asText());
                assertEquals(recovered.getOwnerBrokerId(), f.buckets.getBucket(before.getId()).getOwnerBrokerId());
                metrics.rejected("captured-old-source-scope", reply);
                f.await(() -> "DEAD".equals(task(f.store.getRun(run)).getStatus())
                                && f.buckets.getBucket(before.getId()).getOwnerBrokerId().equals(f.store.getRun(run).getBrokerId()),
                        "Foreign ACTIVE owner must adopt and terminate the original no-retry execution");
                assertEquals(original.getExecutionId(), task(f.store.getRun(run)).getExecutionId());
                assertEquals(1, task(f.store.getRun(run)).getCurrentAttemptNo());
                f.release("m5-stale-scope");
                f.evidence("stale source scope rejected after automatic drain failover", Map.of(
                        "before", before, "after", recovered, "reply", reply, "transfer", transfer,
                        "diagnosticFailures", diagnosticFailures.stream().map(Throwable::toString).toList()));
            }
            metrics.success();
        }
    }

    @Test
    void executionRenewAndFixedDelayFeedbackProgressWhileDraining() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.executionLease = Duration.ofSeconds(12);
        settings.requestTimeoutMillis = 45000;
        settings.drainTimeoutMillis = 90000;
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String selected;
            String run;
            String gate = "m5-feedback";
            TaskData selectedTask;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                for (String broker : List.of("A", "B")) {
                    f.proxy("worker-A", broker).setDropPredicate(frame -> frame.getType() == MessageType.DISPATCH_ACK);
                }
                selected = f.trigger(Map.of("dispatch", appoint("worker-A"),
                        "parameters", Map.of("gate", gate), "timeoutMillis", 60000,
                        "schedule", Map.of("type", "FIXED_DELAY", "initialDelayMillis", 300, "intervalMillis", 600000)));
                String triggerId = selected;
                f.await(() -> count(f, "SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?", triggerId) == 1,
                        "Fixed-delay occurrence must produce its actual first Run");
                run = f.jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=?", String.class, selected);
                selectedTask = running(f, run);
                int actualBucket = f.store.getRun(run).getBucketId();
                String actualOwner = f.buckets.getBucket(actualBucket).getOwnerBrokerId();
                String taskId = selectedTask.getId();
                f.proxy("worker-A", actualOwner).setDropPredicate(frame -> frame.getType() == MessageType.DISPATCH_ACK
                        && taskId.equals(frame.getPayload().path("taskId").asText()));
                assertEquals(202, f.request(f.broker(actualOwner), "POST", "/brokers/" + actualOwner + "/drain", null).statusCode());
            }
            final String selectedRun = run;
            final String selectedTrigger = selected;
            final TaskData original = selectedTask;
            int bucket = f.store.getRun(run).getBucketId();
            String source = f.buckets.getBucket(bucket).getOwnerBrokerId();
            String transfer = draining(f, bucket, "LOCAL_ACTIVITY");
            TaskAttempt before = attempts(f, original).get(0);
            f.await(() -> attempts(f, original).get(0).getLeaseRenewSeq() > before.getLeaseRenewSeq(),
                    Duration.ofSeconds(20), "Actual execution lease must renew while Bucket is DRAINING");
            assertEquals("DRAINING", f.buckets.getBucket(bucket).getState());
            f.release(gate);
            f.await(() -> "SUCCESS".equals(f.store.getRun(selectedRun).getStatus()), "Existing Handler must finish while dispatch ACK remains pending");
            f.await(() -> Boolean.TRUE.equals(f.jdbc.queryForObject("SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, selectedRun)),
                    "Fixed-delay feedback must be consumed");
            assertEquals("DRAINING", f.buckets.getBucket(bucket).getState());
            f.await(() -> "LOCAL_ACTIVITY".equals(f.buckets.getTransfer(transfer).getBlockedReason()),
                    "The real pending Dispatch RPC must keep the completed Run Bucket draining");
            assertTrue(f.proxy("worker-A", source).snapshot().stream().anyMatch(frame -> frame.getType() == MessageType.DISPATCH_ACK && frame.isDropped()));
            assertEquals(1, count(f, "SELECT COUNT(*) FROM ast_occurrences o JOIN ast_schedules s ON s.id=o.schedule_id WHERE s.trigger_id=? AND o.status='WAITING'", selectedTrigger));
            assertEquals(1, attempts(f, original).size());
            try {
                f.await(() -> "COMPLETED".equals(f.buckets.getTransfer(transfer).getStatus()), Duration.ofSeconds(65),
                        "The original finite Dispatch RPC must expire before normal handoff completes");
            } catch (AssertionError failure) {
                diagnostics(f, "renew/feedback handoff timeout");
                throw failure;
            }
            int triggerBucket = f.buckets.bucketFor(selectedTrigger);
            f.await(() -> {
                String owner = f.buckets.getBucket(triggerBucket).getOwnerBrokerId();
                var response = f.request(f.broker(owner), "POST", "/triggers/" + selectedTrigger + "/disable", null);
                if (response.statusCode() == 409) {
                    return false;
                }
                assertEquals(200, response.statusCode(), response.body());
                return true;
            }, "Current trigger owner must accept disable after transfer");
            f.evidence("ExecutionRenew and fixed-delay Feedback complete during normal drain", Map.of(
                    "run", selectedRun, "trigger", selectedTrigger, "transfer", transfer,
                    "renewBefore", before.getLeaseRenewSeq(), "renewAfter", attempts(f, original).get(0).getLeaseRenewSeq()));
        }
    }

    @Test
    void expiredAttemptRecoversAndRetriesWhileAutomaticTransferDrains() throws Exception {
        ClusterFixture.RebalanceSettings settings = new ClusterFixture.RebalanceSettings();
        settings.executionLease = Duration.ofSeconds(9);
        settings.drainTimeoutMillis = 60000;
        try (ClusterFixture f = ClusterFixture.expandingRebalance(settings)) {
            balanced(f, Map.of("A", 32L, "B", 32L));
            String run;
            TaskData first;
            BucketData before;
            try (JvmPause held = holdCoordinator(f)) {
                f.joinBroker("C");
                String trigger = trigger(f, moving(f, null), Map.of("timeoutMillis", 60000,
                        "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                        "dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                        "parameters", Map.of("gate", "m5-recovery-drain", "gateByAttempt", true, "ignoreInterrupt", true)));
                run = f.fire(trigger);
                first = running(f, run);
                before = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            }
            String transfer = draining(f, before.getId(), "DATABASE_ACTIVITY");
            TaskAttempt initial = attempts(f, first).get(0);
            f.await(() -> attempts(f, first).get(0).getLeaseRenewSeq() > initial.getLeaseRenewSeq(),
                    Duration.ofSeconds(20), "Attempt 1 must renew while the Bucket is DRAINING");
            FrameFaultProxy proxy = f.proxy(first.getWorkerId(), before.getOwnerBrokerId());
            proxy.setDropPredicate(frame -> frame.getType() == MessageType.LEASE_RENEW
                    && first.getId().equals(frame.getPayload().path("taskId").asText())
                    && frame.getPayload().path("attemptNo").asInt() == 1);
            f.await(() -> proxy.snapshot().stream().anyMatch(frame -> frame.getType() == MessageType.LEASE_RENEW && frame.isDropped()),
                    "A real Attempt 1 renewal must be dropped while other traffic remains connected");
            TaskAttempt lastGrant = attempts(f, first).get(0);
            f.await(() -> now(f) >= lastGrant.getLeaseExpireAt().toEpochMilli(), Duration.ofSeconds(20),
                    "Database time must reach the observed Attempt 1 lease expiry");
            f.await(() -> {
                TaskData current = task(f.store.getRun(run));
                return current.getCurrentAttemptNo() == 2 && "RUNNING".equals(current.getStatus());
            }, Duration.ofSeconds(30), "Recovery scanner must revoke the expired Attempt and dispatch its retry");
            assertEquals("DRAINING", f.buckets.getBucket(before.getId()).getState());
            List<TaskAttempt> recovered = attempts(f, first);
            assertEquals(2, recovered.size());
            assertEquals("LOST", recovered.get(0).getStatus().name());
            assertFalse(recovered.get(0).getFinishedTime().isBefore(lastGrant.getLeaseExpireAt()));
            assertEquals(first.getExecutionId(), task(f.store.getRun(run)).getExecutionId());
            JsonNode stale = f.control(f.worker(first.getWorkerId()), Map.of("command", "fenced-report", "type", "TASK_SUCCESS",
                    "taskId", first.getId(), "attemptNo", 1, "fencingToken", recovered.get(0).getFencingToken().toString(),
                    "rpcPort", f.workerPort(first.getWorkerId(), before.getOwnerBrokerId())));
            assertEquals("STALE_ATTEMPT", stale.path("rejectionCode").asText());
            assertEquals("DRAINING", f.buckets.getTransfer(transfer).getStatus());
            f.release("m5-recovery-drain:2");
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "The authorized retry must complete");
            f.release("m5-recovery-drain:1");
            completedTransfer(f, transfer);
            assertEquals(List.of("LOST", "SUCCESS"), attempts(f, first).stream().map(value -> value.getStatus().name()).toList());
            f.evidence("execution recovery and retry progress while automatic handoff drains", Map.of(
                    "run", run, "transfer", transfer, "lastGrant", lastGrant, "attempts", attempts(f, first), "staleReply", stale));
        }
    }

}
