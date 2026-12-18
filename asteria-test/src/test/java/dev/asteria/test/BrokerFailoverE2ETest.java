package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** Real MySQL, HTTP and Netty failover tests; every scenario owns its schema and child JVMs. */
class BrokerFailoverE2ETest {
    @Test
    void killedOwnerIsNotClaimedBeforeExpiryAndAll64MappingsRemainUnique() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2);
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerFailoverE2ETest.killedOwnerIsNotClaimedBeforeExpiryAndAll64MappingsRemainUnique", "kill")) {
            List<BucketData> original = owned(f, "A");
            assertFalse(original.isEmpty());
            metrics.bucket(original.get(0));
            metrics.fault(() -> kill(f.a));
            long minimumExpiry = original.stream().mapToLong(b -> b.getLeaseExpireAt().toEpochMilli()).min().orElseThrow();
            f.await(() -> {
                if (dbNow(f) >= minimumExpiry) {
                    return true;
                }
                for (BucketData before : original) {
                    assertEquals("A", f.buckets.getBucket(before.getId()).getOwnerBrokerId(),
                            "No takeover is permitted while the old database lease remains valid");
                }
                return false;
            }, Duration.ofSeconds(15), "Old database leases did not expire");
            awaitTransferred(f, original, Set.of("B"));
            assertMapping(f);
            f.evidence("killed owner expiry and 64 unique bucket mappings", Map.of("oldBuckets", original.size()));
            metrics.success();
        }
    }

    @Test
    void threeBrokersCompeteWithoutDoubleEpochAndManyExpiredBucketsMakeProgress() throws Exception {
        try (ClusterFixture f = new ClusterFixture(3);
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerFailoverE2ETest.threeBrokersCompeteWithoutDoubleEpochAndManyExpiredBucketsMakeProgress", "concurrent-failover")) {
            List<BucketData> original = owned(f, "A");
            assertTrue(original.size() >= 16);
            metrics.bucket(original.get(0));
            metrics.fault(() -> kill(f.a));
            awaitTransferred(f, original, Set.of("B", "C"));
            assertMapping(f);
            for (BucketData before : original) {
                assertEquals(before.getEpoch() + 1, f.buckets.getBucket(before.getId()).getEpoch(),
                        "Competing scanners must commit one claim for a single expired owner epoch");
            }
            assertEquals(Set.of("B", "C"), original.stream()
                    .map(before -> f.buckets.getBucket(before.getId()).getOwnerBrokerId()).collect(Collectors.toSet()));
            f.evidence("three Broker competition and bounded backlog progress", Map.of("claimed", original.size()));
            metrics.success();
        }
    }

    @Test
    void claimantKilledAfterCommittedRecoveringIsReclaimedAtHigherEpoch() throws Exception {
        try (ClusterFixture f = new ClusterFixture(3);
             JvmPause barrier = JvmPause.attach(f.b.debugPort)) {
            List<BucketData> original = owned(f, "A");
            barrier.holdMethod("dev.asteria.storage.JdbcBucketOwnershipRepository", "activate");
            barrier.breakAtMethod("dev.asteria.broker.cluster.BucketLeaseManager", "acceptFailover");
            try (JvmPause blockedC = JvmPause.attach(f.c.debugPort)) {
                // Keep C's membership and lease renewals healthy while withholding only its claim threads.
                blockedC.holdMethod("dev.asteria.storage.JdbcBucketOwnershipRepository", "tryFailover");
                kill(f.a);
                barrier.awaitMethod("acceptFailover", Duration.ofSeconds(40));
                List<BucketData> committed = original.stream().map(before -> f.buckets.getBucket(before.getId()))
                        .filter(current -> "B".equals(current.getOwnerBrokerId()) && "RECOVERING".equals(current.getState()))
                        .toList();
                assertFalse(committed.isEmpty(), "Method-entry barrier must observe an already committed RECOVERING claim");
                for (BucketData claim : committed) {
                    assertEquals(original.stream().filter(old -> old.getId() == claim.getId()).findFirst().orElseThrow()
                            .getEpoch() + 1, claim.getEpoch());
                }
                kill(f.b);
                blockedC.close();
                f.await(() -> committed.stream().allMatch(claim -> {
                    BucketData current = f.buckets.getBucket(claim.getId());
                    return "C".equals(current.getOwnerBrokerId()) && current.getEpoch() == claim.getEpoch() + 1
                            && "ACTIVE".equals(current.getState());
                }), Duration.ofSeconds(50), "C must reclaim B's committed empty RECOVERING claims at higher epochs");
                f.evidence("crash after claim COMMIT before activation", Map.of("committedBuckets",
                        committed.stream().map(BucketData::getId).toList()));
            }
        }
    }

    @Test
    void pauseShorterThanLeaseRenewsSameEpoch() throws Exception {
        try (ClusterFixture f = new ClusterFixture(3);
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerFailoverE2ETest.pauseShorterThanLeaseRenewsSameEpoch", "pause-short")) {
            String trigger = f.triggerOwned("A", Map.of("parameters", Map.of("gate", "m6-short-broker-pause")));
            String run = f.fire(trigger);
            TaskData originalTask = running(f, run);
            BucketData before = f.buckets.getBucket(f.store.getRun(run).getBucketId());
            f.await(() -> f.buckets.getBucket(before.getId()).getLeaseExpireAt().toEpochMilli() > dbNow(f) + 6500,
                    "A must have enough unexpired database lease for the short pause");
            BucketData fresh = f.buckets.getBucket(before.getId());
            metrics.bucket(fresh).execution(run, false, "Original Attempt remains valid; no retry is expected")
                    .noTakeover("Pause ends before the persisted Bucket lease; the same owner and epoch renew");
            metrics.fact("pauseBoundary", "Short whole-JVM pause; no source quiescence claim is made, and no foreign progress while holding source locks is promised");
            metrics.faultBeginning();
            try (JvmPause pause = f.pause(f.a)) {
                metrics.faultAcknowledged();
                long until = dbNow(f) + 1200;
                f.await(() -> dbNow(f) >= until, "Database time must advance during the real VM pause");
                assertEquals("A", f.buckets.getBucket(before.getId()).getOwnerBrokerId());
                assertEquals(fresh.getEpoch(), f.buckets.getBucket(before.getId()).getEpoch());
                pause.resume();
            }
            f.await(() -> f.buckets.getBucket(before.getId()).getLeaseExpireAt().isAfter(fresh.getLeaseExpireAt()),
                    "Resumed A must renew its existing grant");
            assertEquals("A", f.buckets.getBucket(before.getId()).getOwnerBrokerId());
            assertEquals(fresh.getEpoch(), f.buckets.getBucket(before.getId()).getEpoch());
            f.release("m6-short-broker-pause");
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Original business must complete after short pause");
            assertEquals(originalTask.getExecutionId(), task(f.store.getRun(run)).getExecutionId());
            assertEquals(1, task(f.store.getRun(run)).getCurrentAttemptNo());
            metrics.success();
        }
    }

    @Test
    void expiredPausedOwnerCannotApplyCapturedScopeOrFailBack() throws Exception {
        try (ClusterFixture f = new ClusterFixture(3)) {
            String trigger = f.triggerOwned("A", Map.of("parameters", Map.of("gate", "late-owner", "ignoreInterrupt", true)));
            String run = f.fire(trigger);
            TaskData task = running(f, run);
            JsonNode captured = f.control(f.a, Map.of("command", "capture-ack", "taskId", task.getId()));
            BucketData before = f.buckets.getBucket(f.buckets.bucketFor(trigger));
            try (JvmPause pause = f.pause(f.a)) {
                f.await(() -> !"A".equals(f.buckets.getBucket(before.getId()).getOwnerBrokerId()),
                        Duration.ofSeconds(35), "Another Broker must claim expired A");
                f.await(() -> "ACTIVE".equals(f.buckets.getBucket(before.getId()).getState())
                                && "DEAD".equals(task(f.store.getRun(run)).getStatus()),
                        "P4-M4 adoption and original-lease recovery must finish before measuring stale-owner mutation");
                BucketData claimed = f.buckets.getBucket(before.getId());
                String history = history(f, run, task.getId());
                pause.resume();
                JsonNode result = f.control(f.a, Map.of("command", "apply", "key", captured.path("key").asText()));
                assertEquals("REJECTED", result.path("disposition").asText());
                assertEquals("BROKER_FENCED", result.path("rejectionCode").asText());
                callbackEvidence(f, task, "resumed owner before stale callback", "");
                f.await(() -> f.control(f.worker(task.getWorkerId()), Map.of("command", "status"))
                        .path("registered").asInt() == 3, "Worker must reconnect its real Netty session to resumed A");
                Map<String, Object> reportCommand = Map.of("command", "fenced-report",
                        "type", "TASK_SUCCESS", "taskId", task.getId(), "attemptNo", task.getCurrentAttemptNo(),
                        "fencingToken", Long.toString(task.getLastFencingToken()),
                        "rpcPort", f.workerPort(task.getWorkerId(), "A"));
                java.util.concurrent.atomic.AtomicReference<JsonNode> reply = new java.util.concurrent.atomic.AtomicReference<>();
                java.util.concurrent.atomic.AtomicReference<String> lastFailure = new java.util.concurrent.atomic.AtomicReference<>("");
                try {
                    f.await(() -> {
                        try {
                            reply.set(f.control(f.worker(task.getWorkerId()), reportCommand));
                            return true;
                        } catch (AssertionError unavailable) {
                            lastFailure.set(String.valueOf(unavailable.getMessage()));
                            if (unavailable.getMessage() != null
                                    && (unavailable.getMessage().contains("ClosedChannelException")
                                    || unavailable.getMessage().contains("NoSuchElementException"))) {
                                // Registration and the captured socket can change before the actual Netty write.
                                return false;
                            }
                            throw unavailable;
                        }
                    }, "A real stale report must receive an ACK after the resumed Broker connection reconnects");
                } catch (AssertionError failure) {
                    callbackEvidence(f, task, "stale callback failure diagnostics", lastFailure.get());
                    throw failure;
                }
                JsonNode report = reply.get();
                callbackEvidence(f, task, "stale callback actual ACK diagnostics", report.toString());
                assertEquals("REJECTED", report.path("disposition").asText());
                assertEquals("BROKER_FENCED", report.path("rejectionCode").asText());
                assertEquals(task.getExecutionId(), report.path("executionId").asText());
                assertEquals(task.getCurrentAttemptNo(), report.path("attemptNo").asInt());
                assertEquals(Long.toString(task.getLastFencingToken()), report.path("fencingToken").asText());
                long until = dbNow(f) + 11000;
                f.await(() -> {
                    BucketData current = f.buckets.getBucket(before.getId());
                    assertEquals(claimed.getOwnerBrokerId(), current.getOwnerBrokerId());
                    assertEquals(claimed.getEpoch(), current.getEpoch());
                    assertEquals(history, history(f, run, task.getId()));
                    return dbNow(f) >= until;
                }, Duration.ofSeconds(15), "Resumed stale owner must not fail back");
                DeliveryEvidence.zero(f, "stale_broker_state_overwrites", task.getId(),
                        history.equals(history(f, run, task.getId())) ? 0 : 1);
            }
            f.release("late-owner");
        }
    }

    @Test
    void foreignRunningAttemptIsAdoptedAndRecoveredAfterItsOriginalLeaseExpires() throws Exception {
        try (ClusterFixture f = new ClusterFixture(3)) {
            String trigger = f.triggerOwned("A", Map.of("parameters", Map.of("gate", "foreign-run", "ignoreInterrupt", true)));
            String run = f.fire(trigger);
            TaskData task = running(f, run);
            int bucket = f.store.getRun(run).getBucketId();
            kill(f.a);
            var original = new dev.asteria.storage.TaskAttemptRepository(f.jdbc.getDataSource()).find(task.getId(), 1).orElseThrow();
            f.await(() -> !"A".equals(f.buckets.getBucket(bucket).getOwnerBrokerId()),
                    Duration.ofSeconds(35), "Foreign running Bucket must be claimed");
            f.await(() -> "ACTIVE".equals(f.buckets.getBucket(bucket).getState())
                            && f.buckets.getBucket(bucket).getOwnerBrokerId().equals(f.store.getRun(run).getBrokerId()),
                    "P4-M4 adopts legitimate foreign work before activating its Bucket");
            f.await(() -> "DEAD".equals(task(f.store.getRun(run)).getStatus()), "Expired no-retry attempt must become DEAD");
            var recovered = new dev.asteria.storage.TaskAttemptRepository(f.jdbc.getDataSource()).find(task.getId(), 1).orElseThrow();
            assertEquals("LOST", recovered.getStatus().name());
            assertEquals(original.getFencingToken(), recovered.getFencingToken());
            assertEquals(original.getAuthorizingBucketEpoch(), recovered.getAuthorizingBucketEpoch());
            assertEquals(task.getExecutionId(), task(f.store.getRun(run)).getExecutionId());
            assertEquals(1, task(f.store.getRun(run)).getCurrentAttemptNo());
            f.release("foreign-run");
        }
    }

    @Test
    void foreignUnknownHistoryIsAdoptedWithoutInventingAnExtraAttempt() throws Exception {
        try (ClusterFixture f = new ClusterFixture(3)) {
            String trigger = f.triggerOwned("A", Map.of("timeoutMillis", 400,
                    "parameters", Map.of("gate", "foreign-unknown", "ignoreInterrupt", true)));
            String run = f.fire(trigger);
            f.await(() -> "UNKNOWN".equals(f.store.getRun(run).getStatus()),
                    "Unconfirmed business stop must become UNKNOWN before owner failure");
            TaskData task = task(f.store.getRun(run));
            kill(f.a);
            var original = new dev.asteria.storage.TaskAttemptRepository(f.jdbc.getDataSource()).find(task.getId(), 1).orElseThrow();
            int bucket = f.store.getRun(run).getBucketId();
            f.await(() -> !"A".equals(f.buckets.getBucket(bucket).getOwnerBrokerId()),
                    Duration.ofSeconds(35), "Foreign UNKNOWN bucket must be claimed");
            f.await(() -> "ACTIVE".equals(f.buckets.getBucket(bucket).getState())
                            && f.buckets.getBucket(bucket).getOwnerBrokerId().equals(f.store.getRun(run).getBrokerId()),
                    "P4-M4 activates adopted UNKNOWN history without declaring failure from disconnection alone");
            f.await(() -> "DEAD".equals(task(f.store.getRun(run)).getStatus()), "Original expired lease must become LOST without retry");
            var recovered = new dev.asteria.storage.TaskAttemptRepository(f.jdbc.getDataSource()).find(task.getId(), 1).orElseThrow();
            assertEquals("LOST", recovered.getStatus().name());
            assertEquals(original.getFencingToken(), recovered.getFencingToken());
            assertEquals(original.getAuthorizingBucketEpoch(), recovered.getAuthorizingBucketEpoch());
            assertEquals(1, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_task_attempts WHERE task_id=?",
                    Integer.class, task.getId()));
            f.release("foreign-unknown");
        }
    }

    @Test
    void expiredDrainingAbortsTransferAndRejectsOldActions() throws Exception {
        try (ClusterFixture f = new ClusterFixture(3);
             BrokerHaMetrics metrics = new BrokerHaMetrics(f, "BrokerFailoverE2ETest.expiredDrainingAbortsTransferAndRejectsOldActions", "manual-rebalance-failover")) {
            String trigger = f.triggerOwned("A", Map.of("parameters", Map.of("gate", "draining", "ignoreInterrupt", true)));
            String run = f.fire(trigger);
            running(f, run);
            int bucket = f.store.getRun(run).getBucketId();
            String transfer = f.json(f.a, "POST", "/bucket-transfers", Map.of("bucketId", bucket,
                    "targetBrokerId", "B")).path("id").asText();
            assertEquals("DRAINING", f.buckets.getBucket(bucket).getState());
            metrics.bucket(f.buckets.getBucket(bucket)).execution(run, false, "The original no-retry execution becomes LOST/DEAD; no new Attempt is allowed").transfer(transfer);
            metrics.fact("pauseBoundary", "Existing whole-JVM manual-drain pause may retain in-flight locks; no general lock-free takeover bound is claimed. ACTIVE/adoption/DEAD is required after resume");
            metrics.faultBeginning();
            try (JvmPause pause = f.pause(f.a)) {
                metrics.faultAcknowledged();
                f.await(() -> !"A".equals(f.buckets.getBucket(bucket).getOwnerBrokerId()),
                        Duration.ofSeconds(35), "Expired DRAINING owner must be claimed");
                assertEquals("ABORTED_FAILOVER", f.buckets.getTransfer(transfer).getStatus());
                assertNull(f.buckets.getBucket(bucket).getTransferId());
                pause.resume();
                var cancelled = f.request(f.a, "POST", "/bucket-transfers/" + transfer + "/cancel", null);
                assertEquals(409, cancelled.statusCode(), cancelled.body());
                assertEquals(409, f.request(f.a, "POST", "/triggers/" + trigger + "/fire", null).statusCode());
                assertEquals("ABORTED_FAILOVER", f.buckets.getTransfer(transfer).getStatus());
            }
            f.await(() -> "ACTIVE".equals(f.buckets.getBucket(bucket).getState())
                            && f.buckets.getBucket(bucket).getOwnerBrokerId().equals(f.store.getRun(run).getBrokerId())
                            && "DEAD".equals(task(f.store.getRun(run)).getStatus()),
                    "Existing recovery must adopt the Run, activate the Bucket and terminate its no-retry Attempt");
            assertEquals(1, task(f.store.getRun(run)).getCurrentAttemptNo());
            f.release("draining");
            metrics.success();
        }
    }

    @Test
    void emptyClaimResumesManualScheduleAndOccurrenceThroughActualNetty() throws Exception {
        try (ClusterFixture f = new ClusterFixture(2)) {
            String manual = f.triggerOwned("A", Map.of());
            String scheduled = f.triggerOwned("A", Map.of("schedule", Map.of("type", "FIXED_RATE", "intervalMillis", 1200)));
            f.disable(scheduled);
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=? "
                    + "AND status NOT IN ('SUCCESS','FAILED')", Integer.class, scheduled) == 0,
                    "Existing scheduled work must quiesce before killing the owner");
            List<BucketData> old = owned(f, "A");
            kill(f.a);
            awaitTransferred(f, old, Set.of("B"));
            String run = f.fire(manual);
            f.await(() -> "SUCCESS".equals(f.store.getRun(run).getStatus()), "Claimed manual root must complete");
            f.assertProcessResult(task(f.store.getRun(run)));
            long before = f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?", Long.class, scheduled);
            f.json(f.b, "POST", "/triggers/" + scheduled + "/enable", null);
            f.await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=? AND status='SUCCESS'",
                    Long.class, scheduled) >= before + 2, "Claimed Schedule and Occurrence must produce new real executions");
            f.disable(scheduled);
            assertEquals(0, f.jdbc.queryForObject("SELECT COUNT(*) FROM (SELECT occurrence_id FROM ast_runs "
                    + "WHERE occurrence_id IS NOT NULL GROUP BY occurrence_id HAVING COUNT(*)>1) duplicates", Integer.class));
            f.evidence("claimed manual Schedule Occurrence Netty execution", Map.of("manualRun", run, "schedule", scheduled));
        }
    }

    private static List<BucketData> owned(ClusterFixture f, String owner) {
        return f.buckets.buckets().stream().filter(b -> owner.equals(b.getOwnerBrokerId())).toList();
    }

    private static void kill(ClusterFixture.Child child) throws Exception {
        child.process.destroyForcibly();
        assertTrue(child.process.waitFor(10, TimeUnit.SECONDS), child.logs());
    }

    private static void awaitTransferred(ClusterFixture f, List<BucketData> original, Set<String> targets) throws Exception {
        f.await(() -> original.stream().allMatch(before -> {
            BucketData current = f.buckets.getBucket(before.getId());
            return targets.contains(current.getOwnerBrokerId()) && current.getEpoch() == before.getEpoch() + 1
                    && "ACTIVE".equals(current.getState()) && current.getLeaseExpireAt().toEpochMilli() > dbNow(f);
        }), Duration.ofSeconds(50), "Every expired empty Bucket must become ACTIVE at exactly one next epoch");
    }

    private static void assertMapping(ClusterFixture f) {
        assertEquals(64, f.buckets.buckets().size());
        assertEquals(64, f.buckets.buckets().stream().map(BucketData::getId).distinct().count());
        assertEquals(64, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets b JOIN ast_brokers m "
                + "ON b.owner_broker_id=m.id AND b.owner_instance_id=m.instance_id WHERE b.state='ACTIVE' "
                + "AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Integer.class));
    }

    private static long dbNow(ClusterFixture f) {
        return f.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
    }

    private static TaskData running(ClusterFixture f, String run) throws Exception {
        f.await(() -> "RUNNING".equals(task(f.store.getRun(run)).getStatus()), "Attempt must really start");
        TaskData task = task(f.store.getRun(run));
        f.await(() -> f.calls(f.worker(task.getWorkerId()), task.getId()) == 1, "Worker JVM must enter Handler");
        return task;
    }

    private static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private static String history(ClusterFixture f, String run, String task) {
        var tx = new org.springframework.transaction.support.TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(f.jdbc.getDataSource()));
        tx.setIsolationLevel(java.sql.Connection.TRANSACTION_REPEATABLE_READ);
        return tx.execute(status -> Json.write(Map.of(
                "run", f.jdbc.queryForMap("SELECT * FROM ast_runs WHERE id=?", run),
                "jobs", f.jdbc.queryForList("SELECT * FROM ast_jobs WHERE run_id=? ORDER BY id", run),
                "task", f.jdbc.queryForMap("SELECT * FROM ast_tasks WHERE id=?", task),
                "attempts", f.jdbc.queryForList("SELECT * FROM ast_task_attempts WHERE task_id=? ORDER BY attempt_no", task))));
    }

    private static void callbackEvidence(ClusterFixture f, TaskData task, String scenario, String lastFailure)
            throws Exception {
        var health = f.request(f.a, "GET", "/health", null);
        f.evidence(scenario, Map.of("healthStatus", health.statusCode(), "healthBody", health.body(),
                "member", f.jdbc.queryForMap("SELECT * FROM ast_brokers WHERE id='A'"),
                "worker", f.control(f.worker(task.getWorkerId()), Map.of("command", "status")),
                "lastReply", lastFailure, "frames", f.proxy(task.getWorkerId(), "A").snapshot(),
                "proxyFailures", f.proxy(task.getWorkerId(), "A").failures().stream().map(Throwable::toString).toList()));
    }
}
