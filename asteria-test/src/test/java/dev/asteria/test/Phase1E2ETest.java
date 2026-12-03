package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.JobData;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.AttemptStatus;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import dev.asteria.test.ClusterFixture.Child;

/** Phase 1 regression and Phase 2 acceptance across five real child JVMs and isolated MySQL. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Phase1E2ETest {
    private ClusterFixture fixture;

    @BeforeAll
    void startFiveProcesses() throws Exception {
        fixture = new ClusterFixture(true, 3000, 3000, Duration.ofSeconds(3), 2, false, 64);
        Set<Long> pids = new HashSet<>();
        for (Child child : fixture.children) {
            assertTrue(child.process.isAlive(), child.logs());
            assertNotEquals(ProcessHandle.current().pid(), child.process.pid());
            assertTrue(pids.add(child.process.pid()), "Each Broker and Worker must have a distinct PID");
        }
        assertEquals(5, pids.size());
        for (Child worker : fixture.workers) {
            assertEquals(worker.process.pid(), fixture.control(worker, Map.of("command", "status")).path("pid").asLong());
        }
        fixture.evidence("topology: two Broker JVMs and three Worker JVMs", Map.of("pids", pids,
                "processes", fixture.children.stream().map(child -> Map.of("id", child.id, "pid", child.process.pid(),
                        "role", child.control == 0 ? "BROKER" : "WORKER")).toList()));
    }

    @AfterAll
    void stopOnlyOwnedProcessesAndDropOwnedSchema() throws Exception {
        if (fixture != null) {
            fixture.close();
        }
    }

    @Test
    @Order(1)
    void basicManualAndAllScheduleTypes() throws Exception {
        String success = fixture.trigger(Map.of("parameters", Map.of("value", 42)));
        RunData completed = fixture.completed(success, "SUCCESS");
        fixture.assertProcessResult(task(completed));
        List<TaskAttempt> firstHistory = new TaskAttemptRepository(fixture.jdbc.getDataSource())
                .listByTask(task(completed).getId());
        assertEquals(1, task(completed).getCurrentAttemptNo());
        assertEquals(List.of("SUCCESS"), firstHistory.stream().map(attempt -> attempt.getStatus().name()).toList());
        assertEquals(1, firstHistory.get(0).getAttemptNo());
        assertEquals(42, result(task(completed)).path("input").path("value").asInt());
        RunData failed = fixture.completed(fixture.trigger(Map.of("parameters", Map.of("fail", true))), "FAILED");
        assertTrue(task(failed).getErrorMessage().contains("expected execution failure"));
        assertNotNull(task(failed).getStartedTime());
        assertNotNull(task(failed).getFinishedTime());
        fixture.evidence("manual success / handler failure", Map.of("successRun", completed.getId(), "failureRun", failed.getId()));

        String cron5 = fixture.trigger(Map.of("schedule", Map.of("type", "CRON", "cron", "0 0 * * *")));
        fixture.disable(cron5);
        assertEquals("0 0 0 * * *", fixture.jdbc.queryForObject(
                "SELECT cron_expression FROM ast_schedules WHERE trigger_id=?", String.class, cron5));
        String cron = fixture.trigger(Map.of("schedule", Map.of("type", "CRON", "cron", "*/1 * * * * *")));
        List<RunData> cronRuns = fixture.scheduled(cron, 2);
        assertTrue(cronRuns.stream().allMatch(run -> run.getOccurrenceId() != null));
        String rate = fixture.trigger(Map.of("schedule", Map.of("type", "FIXED_RATE", "intervalMillis", 700),
                "parameters", Map.of("durationMillis", 900)));
        List<RunData> rateRuns = fixture.scheduled(rate, 2);
        long firstPlanned = fixture.planned(rateRuns.get(0));
        long secondPlanned = fixture.planned(rateRuns.get(1));
        assertTrue(secondPlanned - firstPlanned >= 700, "Fixed rate follows planned time");
        assertEquals(0, (secondPlanned - firstPlanned) % 700, "Fixed rate retains its original interval phase");
        assertTrue(secondPlanned < task(rateRuns.get(0)).getFinishedTime().toEpochMilli() + 700,
                "Fixed rate must not wait for previous completion plus its interval");
        String delay = fixture.trigger(Map.of("schedule", Map.of("type", "FIXED_DELAY", "intervalMillis", 650),
                "parameters", Map.of("durationMillis", 200)));
        List<RunData> delayRuns = fixture.scheduled(delay, 2);
        assertTrue(fixture.planned(delayRuns.get(1)) >= task(delayRuns.get(0)).getFinishedTime().toEpochMilli() + 650,
                "Fixed delay begins after the whole previous Run finishes");
        fixture.evidence("five/six field Cron, Fixed Rate, Fixed Delay", Map.of(
                "cronRuns", cronRuns.stream().map(RunData::getId).toList(),
                "rateRuns", rateRuns.stream().map(RunData::getId).toList(),
                "delayRuns", delayRuns.stream().map(RunData::getId).toList()));
    }

    @Test
    @Order(2)
    void registrationHeartbeatReconnectFilteringAndFourStrategies() throws Exception {
        long heartbeat = fixture.jdbc.queryForObject("SELECT MIN(received_at_ms) FROM ast_worker_presence", Long.class);
        fixture.await(() -> fixture.jdbc.queryForObject("SELECT MIN(received_at_ms) FROM ast_worker_presence", Long.class)
                > heartbeat, "All six presences must receive a real heartbeat");
        Child a = fixture.worker("worker-A");
        JsonNode disconnected = fixture.control(a, Map.of("command", "disconnect"));
        Set<Integer> oldConnections = new HashSet<>();
        disconnected.path("previousConnections").forEach(value -> oldConnections.add(value.asInt()));
        assertEquals(2, oldConnections.size());
        fixture.await(() -> {
            JsonNode status = fixture.control(a, Map.of("command", "status"));
            return status.path("registered").asInt() == 2 && status.path("connections").size() == 2
                    && java.util.stream.StreamSupport.stream(status.path("connections").spliterator(), false)
                    .noneMatch(value -> oldConnections.contains(value.asInt()));
        }, "Worker must replace both disconnected connections and register again");
        fixture.registered();

        RunData executor = fixture.completed(fixture.trigger(Map.of("executorName", "only-A")), "SUCCESS");
        assertEquals("worker-A", task(executor).getWorkerId());
        RunData missing = fixture.completed(fixture.trigger(Map.of("executorName", "not-registered")), "FAILED");
        assertNull(task(missing).getStartedTime());
        Map<String, Object> west = Map.of("loadBalanceType", "RANDOM", "tagFilters",
                List.of(Map.of("tagName", "region", "condition", "equals", "tagValue", "west")));
        String tagged = task(fixture.completed(fixture.trigger(Map.of("dispatch", west)), "SUCCESS")).getWorkerId();
        assertTrue(Set.of("worker-B", "worker-C").contains(tagged));
        RunData mismatch = fixture.completed(fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "APPOINT",
                "workerId", "worker-A", "tagFilters", west.get("tagFilters")))), "FAILED");
        assertNull(task(mismatch).getStartedTime());

        String random = fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "RANDOM")));
        for (int i = 0; i < 8; i++) {
            TaskData selected = task(fixture.completed(random, "SUCCESS"));
            fixture.assertProcessResult(selected);
            assertTrue(Set.of("worker-A", "worker-B", "worker-C").contains(selected.getWorkerId()));
        }
        String roundRobin = fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN")));
        List<String> round = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            round.add(task(fixture.completed(roundRobin, "SUCCESS")).getWorkerId());
        }
        assertEquals(List.of("worker-A", "worker-B", "worker-C", "worker-A", "worker-B", "worker-C"), round);
        String hash = fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "CONSISTENT_HASH", "hashKey", "customer-7")));
        String first = task(fixture.completed(hash, "SUCCESS")).getWorkerId();
        for (int i = 0; i < 3; i++) {
            assertEquals(first, task(fixture.completed(hash, "SUCCESS")).getWorkerId());
        }
        String appointed = fixture.trigger(Map.of("dispatch", appoint("worker-C")));
        assertEquals("worker-C", task(fixture.completed(appointed, "SUCCESS")).getWorkerId());

        String gate = "capacity-" + UUID.randomUUID();
        String capacity = fixture.trigger(Map.of("dispatch", appoint("worker-A"), "parameters", Map.of("gate", gate)));
        String active = fixture.fire(capacity);
        fixture.await(() -> task(fixture.store.getRun(active)).getStatus().equals("RUNNING"), "First capacity Task starts");
        String queued = fixture.fire(capacity);
        fixture.await(() -> fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_worker_presence WHERE worker_id='worker-A' "
                        + "AND active_count=1 AND queued_count=1 AND available_slots=0", Integer.class) == 2,
                "Both Brokers see the same full bounded execution pool");
        RunData rejected = fixture.completed(capacity, "FAILED");
        assertNull(task(rejected).getStartedTime());
        assertEquals(0, fixture.calls(a, task(rejected).getId()));
        fixture.release(gate);
        fixture.waitRun(active, "SUCCESS");
        fixture.waitRun(queued, "SUCCESS");
        fixture.evidence("register, heartbeat, reconnect, executor/tag/capacity filters, Random/RR/Hash/Appoint",
                Map.of("roundRobin", round, "consistentWorker", first, "capacityRejectedRun", rejected.getId()));
    }

    @Test
    @Order(3)
    void broadcastSuccessFailureAndPerTargetRetry() throws Exception {
        String success = fixture.trigger(Map.of("executionMode", "BROADCAST"));
        RunData all = fixture.completed(success, "SUCCESS");
        assertEquals(3, all.getJobs().get(0).getTasks().size());
        assertEquals(Set.of("worker-A", "worker-B", "worker-C"), new HashSet<>(all.getJobs().get(0).getTasks().stream()
                .map(TaskData::getWorkerId).toList()));
        all.getJobs().get(0).getTasks().forEach(fixture::assertProcessResult);
        RunData partial = fixture.completed(fixture.trigger(Map.of("executionMode", "BROADCAST",
                "parameters", Map.of("failWorker", "worker-B"))), "FAILED");
        assertEquals(2, partial.getJobs().get(0).getTasks().stream().filter(task -> task.getStatus().equals("SUCCESS")).count());
        assertEquals(1, partial.getJobs().get(0).getTasks().stream().filter(task -> task.getStatus().equals("DEAD")).count());
        RunData retry = fixture.completed(fixture.trigger(Map.of("executionMode", "BROADCAST",
                "parameters", Map.of("failFirst", 1), "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 350))), "SUCCESS");
        assertEquals(3, retry.getJobs().get(0).getTasks().stream().map(TaskData::getExecutionId).distinct().count());
        TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        for (TaskData task : retry.getJobs().get(0).getTasks()) {
            assertEquals(1, task.getRetryCount());
            assertEquals(2, result(task).path("call").asInt());
            assertEquals(task.getTargetWorkerId(), task.getWorkerId());
            List<TaskAttempt> history = attempts.listByTask(task.getId());
            assertEquals(List.of("FAILED", "SUCCESS"), history.stream().map(attempt -> attempt.getStatus().name()).toList());
            assertEquals(List.of(1, 2), history.stream().map(TaskAttempt::getAttemptNo).toList());
            assertTrue(history.stream().allMatch(attempt -> task.getTargetWorkerId().equals(attempt.getWorkerId())));
            assertEquals(task.getExecutionId(), result(task).path("executionId").asText());
        }
        TaskData child = retry.getJobs().get(0).getTasks().get(0);
        JsonNode beforeDuplicate = Json.tree(retry);
        JsonNode childHistory = Json.tree(attempts.listByTask(child.getId()));
        JsonNode duplicate = fixture.control(fixture.worker(child.getWorkerId()), Map.of("command", "duplicate",
                "taskId", child.getId(), "rpcPort", fixture.workerPort(child.getWorkerId(), retry.getBrokerId())));
        assertFalse(duplicate.has("error"), duplicate.toString());
        assertTrue(duplicate.path("accepted").asBoolean());
        assertEquals(beforeDuplicate, Json.tree(fixture.store.getRun(retry.getId())));
        assertEquals(childHistory, Json.tree(attempts.listByTask(child.getId())));
        assertEquals(2, fixture.calls(fixture.worker(child.getWorkerId()), child.getId()));
        fixture.evidence("broadcast all success, partial failure, fixed-target retry", Map.of(
                "successRun", all.getId(), "failureRun", partial.getId(), "retryRun", retry.getId()));
    }

    @Test
    @Order(4)
    void workflowSerialBranchDiamondAndFailure() throws Exception {
        RunData serial = fixture.workflow(List.of("a", "b"), List.of(edge("start", "a"), edge("a", "b"), edge("b", "end")), false);
        assertEquals("SUCCESS", serial.getStatus());
        assertTrue(nodeTask(serial, "b").getStartedTime().compareTo(nodeTask(serial, "a").getFinishedTime()) >= 0);
        RunData branch = fixture.workflow(List.of("a", "b", "c"), List.of(edge("start", "a"), edge("a", "b"),
                edge("a", "c"), edge("b", "end"), edge("c", "end")), false);
        assertEquals("SUCCESS", branch.getStatus());
        assertTrue(nodeTask(branch, "b").getStartedTime().compareTo(nodeTask(branch, "a").getFinishedTime()) >= 0);
        assertTrue(nodeTask(branch, "c").getStartedTime().compareTo(nodeTask(branch, "a").getFinishedTime()) >= 0);
        RunData diamond = fixture.workflow(List.of("a", "b", "c", "d"), List.of(edge("start", "a"), edge("a", "b"),
                edge("a", "c"), edge("b", "d"), edge("c", "d"), edge("d", "end")), false);
        assertEquals("SUCCESS", diamond.getStatus());
        assertTrue(nodeTask(diamond, "d").getStartedTime().compareTo(nodeTask(diamond, "b").getFinishedTime()) >= 0);
        assertTrue(nodeTask(diamond, "d").getStartedTime().compareTo(nodeTask(diamond, "c").getFinishedTime()) >= 0);
        assertEquals(1, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_jobs WHERE run_id=? AND node_key='d'",
                Integer.class, diamond.getId()));
        RunData failure = fixture.workflow(List.of("a", "b"), List.of(edge("start", "a"), edge("a", "b"), edge("b", "end")), true);
        assertEquals("FAILED", failure.getStatus());
        JobData blocked = failure.getJobs().stream().filter(job -> job.getNodeKey().equals("b")).findFirst().orElseThrow();
        assertEquals("BLOCKED", blocked.getStatus());
        assertTrue(blocked.getTasks().isEmpty());
        fixture.evidence("DAG serial, branch, diamond, failure dependency block", Map.of(
                "serial", serial.getId(), "branch", branch.getId(), "diamond", diamond.getId(), "failure", failure.getId()));
    }

    @Test
    @Order(5)
    void bucketIsolationManualDrainAndBrokerRestartPreserveOwners() throws Exception {
        assertEquals(64, fixture.buckets.buckets().size());
        assertEquals(32, fixture.buckets.buckets().stream().filter(bucket -> bucket.getOwnerBrokerId().equals("A")).count());
        String trigger = fixture.triggerOwned("A", Map.of("dispatch", appoint("worker-B"),
                "parameters", Map.of("gate", "rebalance")));
        int bucket = fixture.buckets.bucketFor(trigger);
        HttpResponse<String> foreign = fixture.request(fixture.b, "POST", "/triggers/" + trigger + "/fire", null);
        assertEquals(409, foreign.statusCode());
        String run = fixture.fire(trigger);
        fixture.await(() -> task(fixture.store.getRun(run)).getStatus().equals("RUNNING"), "Run starts on source");
        String transfer = fixture.json(fixture.b, "POST", "/bucket-transfers", Map.of("bucketId", bucket, "targetBrokerId", "B"))
                .path("id").asText();
        assertEquals("DRAINING", fixture.buckets.getBucket(bucket).getState());
        assertEquals("A", fixture.buckets.getBucket(bucket).getOwnerBrokerId());
        assertEquals(409, fixture.request(fixture.a, "POST", "/triggers/" + trigger + "/fire", null).statusCode());
        fixture.release("rebalance");
        fixture.waitRun(run, "SUCCESS");
        fixture.await(() -> fixture.buckets.getTransfer(transfer).getStatus().equals("COMPLETED"), "Transfer waits for actual drain");
        assertEquals("B", fixture.buckets.getBucket(bucket).getOwnerBrokerId());
        assertEquals(409, fixture.request(fixture.a, "POST", "/triggers/" + trigger + "/fire", null).statusCode());
        assertEquals("B", fixture.completed(trigger, "SUCCESS").getBrokerId());
        List<String> owners = fixture.owners();
        int http = fixture.a.http;
        int rpc = fixture.a.rpc;
        long previousPid = fixture.a.process.pid();
        fixture.a.close();
        fixture.await(() -> fixture.workers.stream().allMatch(worker -> {
            try {
                return fixture.control(worker, Map.of("command", "status")).path("registered").asInt() == 1;
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }), "Workers detect stopped Broker A");
        assertEquals(owners, fixture.owners(), "No automatic failover or ownership redistribution");
        fixture.a = fixture.launchBroker("A", http, rpc);
        fixture.ready(fixture.a);
        fixture.registered();
        fixture.awaitCurrentBrokerBuckets(fixture.a);
        assertNotEquals(previousPid, fixture.a.process.pid());
        assertEquals(owners, fixture.owners());
        String aTrigger = fixture.triggerOwned("A", Map.of());
        assertEquals("A", fixture.completed(aTrigger, "SUCCESS").getBrokerId());
        assertEquals("B", fixture.completed(trigger, "SUCCESS").getBrokerId());
        fixture.evidence("bucket isolation, manual drain/rebalance, stable-ID restart and preserved ownership", Map.of(
                "bucket", bucket, "transfer", transfer, "oldPid", previousPid, "newPid", fixture.a.process.pid()));
    }

    @Test
    @Order(13)
    void retryTimeoutConfirmedStopUnknownAndDuplicateCallback() throws Exception {
        RunData retry = fixture.completed(fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                "parameters", Map.of("failFirst", 2), "retry", Map.of("maxRetry", 2, "retryIntervalMillis", 350))), "SUCCESS");
        assertEquals(2, task(retry).getRetryCount());
        assertEquals(3, result(task(retry)).path("call").asInt());

        RunData duplicate = fixture.completed(fixture.trigger(Map.of("dispatch", appoint("worker-A"))), "SUCCESS");
        TaskData original = task(duplicate);
        Child origin = fixture.broker(duplicate.getBrokerId());
        JsonNode ack = fixture.control(fixture.worker("worker-A"), Map.of("command", "duplicate",
                "taskId", original.getId(), "rpcPort", fixture.workerPort(original.getWorkerId(), origin.id)));
        assertTrue(ack.path("accepted").asBoolean(), "A duplicate SUCCESS must receive an accepted read-only ACK");
        RunData after = fixture.store.getRun(duplicate.getId());
        assertEquals("SUCCESS", after.getStatus());
        assertEquals(original.getFinishedTime(), task(after).getFinishedTime());
        assertEquals(1, fixture.calls(fixture.worker("worker-A"), original.getId()));
        assertEquals(1, after.getJobs().size());
        assertEquals(1, after.getJobs().get(0).getTasks().size());

        String timeout = fixture.trigger(Map.of("dispatch", appoint("worker-B"), "timeoutMillis", 300,
                "parameters", Map.of("gate", "cooperative-timeout")));
        RunData stopped = fixture.completed(timeout, "FAILED");
        assertNotNull(task(stopped).getFinishedTime());
        assertEquals("Task execution stopped after timeout cancellation", task(stopped).getErrorMessage());
        assertTrue(java.util.stream.StreamSupport.stream(fixture.control(fixture.worker("worker-B"),
                Map.of("command", "status")).path("interruptedTasks").spliterator(), false)
                .anyMatch(value -> value.asText().equals(task(stopped).getId())));
        fixture.await(() -> fixture.control(fixture.worker("worker-B"), Map.of("command", "status"))
                .path("active").asInt() == 0, "Confirmed cancellation means business call really exited");
        assertEquals(1, fixture.calls(fixture.worker("worker-B"), task(stopped).getId()));

        String unknownTrigger = fixture.trigger(Map.of("dispatch", appoint("worker-C"), "timeoutMillis", 300,
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 100),
                "parameters", Map.of("gate", "stubborn-timeout", "ignoreInterrupt", true)));
        RunData unknown = fixture.completed(unknownTrigger, "UNKNOWN");
        assertEquals(0, task(unknown).getRetryCount());
        assertNull(task(unknown).getFinishedTime());
        assertEquals(1, fixture.calls(fixture.worker("worker-C"), task(unknown).getId()));
        assertEquals(1, task(unknown).getCurrentAttemptNo());
        TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        assertEquals(List.of("UNKNOWN"), attempts.listByTask(task(unknown).getId()).stream()
                .map(attempt -> attempt.getStatus().name()).toList());
        assertEquals(1, fixture.control(fixture.worker("worker-C"), Map.of("command", "status")).path("active").asInt());
        int bucket = fixture.buckets.bucketFor(unknownTrigger);
        String target = fixture.buckets.getBucket(bucket).getOwnerBrokerId().equals("A") ? "B" : "A";
        String transfer = fixture.json(fixture.a, "POST", "/bucket-transfers", Map.of("bucketId", bucket, "targetBrokerId", target))
                .path("id").asText();
        fixture.await(() -> "UNKNOWN".equals(fixture.buckets.getTransfer(transfer).getBlockedReason()), "UNKNOWN blocks ownership handoff");
        assertEquals("DRAINING", fixture.buckets.getTransfer(transfer).getStatus());
        assertEquals("UNKNOWN", fixture.store.getRun(unknown.getId()).getStatus());
        assertEquals(1, fixture.calls(fixture.worker("worker-C"), task(unknown).getId()));
        assertEquals(1, attempts.listByTask(task(unknown).getId()).size());
        assertEquals(task(unknown).getVersion(), task(fixture.store.getRun(unknown.getId())).getVersion());
        fixture.await(() -> "DEAD".equals(task(fixture.store.getRun(unknown.getId())).getStatus()),
                "Expired UNKNOWN loses internal ownership; total timeout prevents another Attempt");
        assertEquals("LOST", attempts.find(task(unknown).getId(), 1).orElseThrow().getStatus().name());
        fixture.await(() -> "COMPLETED".equals(fixture.buckets.getTransfer(transfer).getStatus()),
                "LOST and DEAD permit internal ownership handoff without proving physical exit");
        assertEquals(1, fixture.control(fixture.worker("worker-C"), Map.of("command", "status")).path("active").asInt());
        fixture.release("stubborn-timeout");
        fixture.await(() -> fixture.control(fixture.worker("worker-C"), Map.of("command", "status"))
                .path("active").asInt() == 0, "Release test-owned residual Handler");
        fixture.evidence("UNKNOWN blocks before expiry; LOST and DEAD settle after expiry without another Attempt", Map.of(
                "retry", retry.getId(), "duplicate", duplicate.getId(), "confirmedStop", stopped.getId(), "unknown", unknown.getId()));
    }

    @Test
    @Order(6)
    void exponentialRetryPersistsDueTimeAcrossRealBrokerAndWorkerProcesses() throws Exception {
        String trigger = fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                "parameters", Map.of("failFirst", 2),
                "retry", Map.of("type", "EXPONENTIAL", "maxAttempts", 3,
                        "baseDelayMillis", 1500, "maxDelayMillis", 3000,
                        "multiplier", 2, "jitterRatio", 0)));
        String runId = fixture.fire(trigger);
        fixture.await(() -> "RETRY_WAIT".equals(task(fixture.store.getRun(runId)).getStatus()),
                "First failed Attempt must persist RETRY_WAIT before retry");
        TaskData waiting = task(fixture.store.getRun(runId));
        assertNotNull(waiting.getNextRetryAt());
        TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        TaskAttempt first = attempts.find(waiting.getId(), 1).orElseThrow();
        assertEquals(1500, Duration.between(first.getFinishedTime(), waiting.getNextRetryAt()).toMillis());
        assertEquals(1, attempts.listByTask(waiting.getId()).size());

        RunData completed = fixture.waitRun(runId, "SUCCESS");
        TaskData task = task(completed);
        List<TaskAttempt> history = attempts.listByTask(task.getId());
        assertEquals(3, history.size());
        assertEquals(3, result(task).path("call").asInt());
        assertEquals(waiting.getExecutionId(), task.getExecutionId());
        assertFalse(history.get(1).getStartedTime().isBefore(waiting.getNextRetryAt()));
        assertTrue(Duration.between(history.get(1).getFinishedTime(), history.get(2).getStartedTime())
                .toMillis() >= 3000);
        fixture.assertProcessResult(task);
        fixture.evidence("exponential retry persists due time and respects doubled delay across five JVMs",
                Map.of("run", runId, "executionId", task.getExecutionId(), "attempts", history.size(),
                        "firstDueTime", waiting.getNextRetryAt().toString()));
    }

    @Test
    @Order(7)
    void deadQueryManualRecoveryAndStaleAttemptRejectionUseRealHttpAndWorkerProcesses() throws Exception {
        String trigger = fixture.triggerOwned("A", Map.of("dispatch", appoint("worker-A"),
                "parameters", Map.of("failFirst", 1)));
        RunData failed = fixture.completed(trigger, "FAILED");
        TaskData dead = task(failed);
        assertEquals("DEAD", dead.getStatus());
        assertEquals(1, dead.getCurrentAttemptNo());
        JsonNode page = fixture.json(fixture.a, "GET", "/tasks/dead?triggerId=" + trigger
                + "&error=expected%20execution%20failure&limit=1", null);
        assertEquals(1, page.path("items").size());
        assertEquals(dead.getId(), page.path("items").get(0).path("task").path("id").asText());
        JsonNode detail = fixture.json(fixture.b, "GET", "/tasks/" + dead.getId(), null);
        assertEquals(dead.getExecutionId(), detail.path("task").path("executionId").asText());
        assertEquals(dead.getVersion(), detail.path("task").path("version").asLong());
        assertEquals("DEAD", detail.path("task").path("status").asText());
        assertEquals(failed.getId(), detail.path("runId").asText());
        assertEquals(trigger, detail.path("triggerId").asText());
        JsonNode before = fixture.json(fixture.a, "GET", "/tasks/" + dead.getId() + "/attempts", null);
        assertEquals(1, before.path("items").size());
        assertEquals("FAILED", before.path("items").get(0).path("status").asText());

        Map<String, Object> request = Map.of("expectedVersion", dead.getVersion(),
                "reason", "verified downstream recovery", "operator", "five-JVM test operator");
        int bucket = failed.getBucketId();
        String transfer = fixture.json(fixture.a, "POST", "/bucket-transfers",
                Map.of("bucketId", bucket, "targetBrokerId", "B")).path("id").asText();
        fixture.await(() -> "COMPLETED".equals(fixture.buckets.getTransfer(transfer).getStatus()),
                "DEAD must be drainable and permit ownership transfer");
        assertEquals("B", fixture.buckets.getBucket(bucket).getOwnerBrokerId());
        assertEquals(409, fixture.request(fixture.a, "POST", "/tasks/" + dead.getId() + "/manual-retry", request).statusCode());
        Child owner = fixture.b;
        HttpResponse<String> accepted = fixture.requestWhenOwned(owner, "POST",
                "/tasks/" + dead.getId() + "/manual-retry", request, bucket);
        assertEquals(202, accepted.statusCode(), accepted.body());
        assertEquals(409, fixture.request(owner, "POST", "/tasks/" + dead.getId() + "/manual-retry", request).statusCode());
        RunData completed = fixture.waitRun(failed.getId(), "SUCCESS");
        TaskData recovered = task(completed);
        assertEquals("B", completed.getBrokerId(), "Current owner must adopt the terminal historical Run");
        assertEquals(dead.getId(), recovered.getId());
        assertEquals(dead.getExecutionId(), recovered.getExecutionId());
        assertEquals(2, recovered.getCurrentAttemptNo());
        assertEquals(0, recovered.getRetryCount());
        assertEquals(2, fixture.calls(fixture.worker("worker-A"), recovered.getId()));
        fixture.assertProcessResult(recovered);
        JsonNode manualDetails = fixture.json(fixture.a, "GET", "/tasks/" + dead.getId(), null);
        assertEquals("verified downstream recovery", manualDetails.path("latestManualRetry").path("reason").asText());
        assertEquals("five-JVM test operator", manualDetails.path("latestManualRetry").path("operator").asText());
        assertEquals("A", manualDetails.path("latestManualRetry").path("previousBrokerId").asText());
        assertEquals("B", manualDetails.path("latestManualRetry").path("brokerId").asText());

        JsonNode history = fixture.json(fixture.b, "GET", "/tasks/" + dead.getId() + "/attempts", null);
        assertEquals(2, history.path("items").size());
        assertEquals("FAILED", history.path("items").get(0).path("status").asText());
        assertEquals("SUCCESS", history.path("items").get(1).path("status").asText());
        assertEquals(1, history.path("items").get(0).path("attemptNo").asInt());
        assertEquals(2, history.path("items").get(1).path("attemptNo").asInt());
        JsonNode stale = fixture.control(fixture.worker("worker-A"), Map.of("command", "stale-success",
                "taskId", dead.getId(), "attemptNo", 1, "rpcPort", fixture.workerPort(dead.getWorkerId(), owner.id)));
        assertFalse(stale.path("accepted").asBoolean(), "Old Attempt must be rejected over the original Worker connection");
        assertEquals(recovered.getVersion(), task(fixture.store.getRun(failed.getId())).getVersion());
        assertEquals(0, fixture.json(fixture.a, "GET", "/tasks/dead?triggerId=" + trigger, null).path("items").size());

        String alwaysFail = fixture.trigger(Map.of("dispatch", appoint("worker-B"), "parameters", Map.of("fail", true)));
        RunData failedAgain = fixture.completed(alwaysFail, "FAILED");
        TaskData another = task(failedAgain);
        HttpResponse<String> retried = fixture.request(fixture.broker(failedAgain.getBrokerId()), "POST",
                "/tasks/" + another.getId() + "/manual-retry",
                Map.of("expectedVersion", another.getVersion(), "reason", "one manual opportunity only"));
        assertEquals(202, retried.statusCode(), retried.body());
        fixture.await(() -> {
            TaskData current = task(fixture.store.getRun(failedAgain.getId()));
            return "DEAD".equals(current.getStatus()) && current.getCurrentAttemptNo() == 2;
        }, "Manual failure must settle as DEAD without reopening automatic retries");
        assertEquals(2, fixture.calls(fixture.worker("worker-B"), another.getId()));
        assertNull(task(fixture.store.getRun(failedAgain.getId())).getNextRetryAt());
        fixture.evidence("DEAD query, manual recovery with stable identity, Attempt history and stale callback rejection",
                Map.of("recoveredRun", failed.getId(), "executionId", dead.getExecutionId(),
                        "recoveredAttempts", 2, "manualFailureRun", failedAgain.getId()));
    }

    @Test
    @Order(8)
    void scheduledManualRecoveryAfterBrokerRestartDoesNotRepeatFixedDelayFeedback() throws Exception {
        String trigger = fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                "parameters", Map.of("failFirst", 1),
                "schedule", Map.of("type", "FIXED_DELAY", "initialDelayMillis", 300, "intervalMillis", 120000)));
        fixture.await(() -> fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?",
                Integer.class, trigger) == 1, "Fixed Delay must create its first scheduled Run");
        String runId = fixture.jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=?", String.class, trigger);
        RunData failed = fixture.waitRun(runId, "FAILED");
        TaskData dead = task(failed);
        assertEquals("DEAD", dead.getStatus());
        assertNotNull(failed.getOccurrenceId());
        fixture.await(() -> Boolean.TRUE.equals(fixture.jdbc.queryForObject(
                "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, runId)),
                "First completion feedback must be consumed before inspecting the Fixed Delay schedule");
        Long nextFireTime = fixture.jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE trigger_id=?",
                Long.class, trigger);
        List<String> occurrences = fixture.jdbc.queryForList("SELECT o.id FROM ast_occurrences o JOIN ast_schedules s "
                + "ON s.id=o.schedule_id WHERE s.trigger_id=? ORDER BY o.id", String.class, trigger);
        assertEquals(2, occurrences.size(), "First failure creates exactly one next Fixed Delay occurrence");
        fixture.disable(trigger);

        Child previous = fixture.broker(failed.getBrokerId());
        long previousPid = previous.process.pid();
        previous.close();
        Child restarted = fixture.launchBroker(previous.id, previous.http, previous.rpc);
        if (previous.id.equals("A")) {
            fixture.a = restarted;
        } else {
            fixture.b = restarted;
        }
        fixture.ready(restarted);
        fixture.registered();
        assertNotEquals(previousPid, restarted.process.pid());
        fixture.await(() -> fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets b "
                        + "JOIN ast_brokers m ON m.id=b.owner_broker_id AND m.instance_id=b.owner_instance_id "
                        + "WHERE b.id=? AND b.owner_broker_id=? AND b.state='ACTIVE' AND m.status='ONLINE' "
                        + "AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)",
                Integer.class, failed.getBucketId(), restarted.id) == 1,
                Duration.ofSeconds(60),
                "Restarted Broker must activate the Run Bucket under its current session");
        HttpResponse<String> accepted = fixture.requestWhenOwned(restarted, "POST",
                "/tasks/" + dead.getId() + "/manual-retry",
                Map.of("expectedVersion", dead.getVersion(), "reason", "manual recovery after stable-ID Broker restart"),
                failed.getBucketId());
        assertEquals(202, accepted.statusCode(), accepted.body());
        fixture.waitRun(runId, "SUCCESS");
        assertEquals(nextFireTime, fixture.jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE trigger_id=?",
                Long.class, trigger));
        assertEquals(occurrences, fixture.jdbc.queryForList("SELECT o.id FROM ast_occurrences o JOIN ast_schedules s "
                + "ON s.id=o.schedule_id WHERE s.trigger_id=? ORDER BY o.id", String.class, trigger));
        assertEquals(Boolean.TRUE, fixture.jdbc.queryForObject("SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?",
                Boolean.class, runId));
        fixture.evidence("Fixed Delay feedback remains consumed across Broker restart and manual recovery",
                Map.of("run", runId, "broker", restarted.id, "previousPid", previousPid,
                        "restartedPid", restarted.process.pid(), "unchangedNextFireTime", nextFireTime));
    }

    @Test
    @Order(12)
    void lateSuccessFromFailedAttemptCannotCompleteRunningRetryAcrossFiveProcesses() throws Exception {
        String gate = "p2-m6-running-retry";
        String trigger = fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                "parameters", Map.of("failFirst", 1, "gate", gate),
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200)));
        Child worker = fixture.worker("worker-A");
        TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        try {
            String runId = fixture.fire(trigger);
            assertFalse(runId.isBlank());
            String runningRunId = runId;
            fixture.await(() -> {
                TaskData current = task(fixture.store.getRun(runningRunId));
                return "RUNNING".equals(current.getStatus()) && current.getCurrentAttemptNo() == 2
                        && fixture.calls(worker, current.getId()) == 2;
            }, "Attempt 1 must fail and Attempt 2 must be inside the gated Handler");
            ExecutionSnapshot beforeSnapshot = fixture.snapshot(runId);
            RunData before = beforeSnapshot.run;
            TaskData running = task(before);
            TaskAttempt first = attempts.find(running.getId(), 1).orElseThrow();
            assertEquals("FAILED", first.getStatus().name());
            assertNotNull(first.getFinishedTime());
            assertEquals("RUNNING", attempts.find(running.getId(), 2).orElseThrow().getStatus().name());
            assertEquals(2, fixture.calls(worker, running.getId()));
            JsonNode historyBefore = Json.tree(beforeSnapshot.attempts);

            JsonNode stale = fixture.control(worker, Map.of("command", "stale-success", "taskId", running.getId(),
                    "attemptNo", 1, "rpcPort", fixture.workerPort(worker.id, before.getBrokerId())));
            assertFalse(stale.has("error"), stale.toString());
            assertFalse(stale.path("accepted").asBoolean(), "Late Attempt 1 SUCCESS must be rejected");
            ExecutionSnapshot afterSnapshot = fixture.snapshot(runId);
            RunData unchanged = afterSnapshot.run;
            assertEquals("RUNNING", unchanged.getStatus());
            assertEquals("RUNNING", unchanged.getJobs().get(0).getStatus());
            assertEquals("RUNNING", task(unchanged).getStatus());
            assertEquals(businessSnapshot(before), businessSnapshot(unchanged),
                    "Stale report cannot change business state or aggregation");
            assertEquals(historyBefore.get(0), Json.tree(afterSnapshot.attempts.get(0)),
                    "Old terminal Attempt history is immutable");
            TaskAttempt currentBefore = beforeSnapshot.attempts.get(1);
            TaskAttempt currentAfter = afterSnapshot.attempts.get(1);
            assertEquals(attemptBusinessSnapshot(currentBefore), attemptBusinessSnapshot(currentAfter));
            assertEquals(currentAfter.getLeaseRenewSeq() - currentBefore.getLeaseRenewSeq(),
                    task(unchanged).getVersion() - running.getVersion(),
                    "Only legitimate renewals may advance version while this Handler remains gated");
            assertNull(task(unchanged).getResult());
            assertEquals(first.getErrorMessage(), attempts.find(running.getId(), 1).orElseThrow().getErrorMessage());
            assertEquals(first.getFinishedTime(), attempts.find(running.getId(), 1).orElseThrow().getFinishedTime());
            assertNull(attempts.find(running.getId(), 1).orElseThrow().getResult());

            fixture.control(worker, Map.of("command", "release", "gate", gate));
            RunData completed = fixture.waitRun(runId, "SUCCESS");
            TaskData success = task(completed);
            assertEquals(running.getExecutionId(), success.getExecutionId());
            assertEquals(2, result(success).path("attemptNo").asInt());
            fixture.assertProcessResult(success);
            assertEquals(List.of("FAILED", "SUCCESS"), attempts.listByTask(success.getId()).stream()
                    .map(attempt -> attempt.getStatus().name()).toList());
            fixture.evidence("Attempt 1 late SUCCESS rejected while Attempt 2 RUNNING; immutable history preserved",
                    Map.of("run", runId, "executionId", success.getExecutionId(), "currentAttemptNo", 2,
                            "versionBeforeStale", running.getVersion(), "versionAfterStale", task(unchanged).getVersion()));
        } finally {
            fixture.control(worker, Map.of("command", "release", "gate", gate));
        }
    }

    @Test
    @Order(9)
    void longHandlerRenewsPastItsInitialExpiryAcrossFiveProcesses() throws Exception {
        String gate = "p3-m2-renewal";
        String runId = fixture.fire(fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                "parameters", Map.of("gate", gate))));
        TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        try {
            fixture.await(() -> {
                TaskData running = task(fixture.store.getRun(runId));
                var attempt = attempts.find(running.getId(), 1);
                return attempt.isPresent() && attempt.get().getLeaseRenewSeq() >= 3
                        && fixture.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)",
                        Long.class) > attempt.get().getDispatchedTime().plusSeconds(3).toEpochMilli();
            }, "RUNNING Handler must renew repeatedly beyond its initial grant");
        } finally {
            fixture.release(gate);
        }
        RunData completed = fixture.waitRun(runId, "SUCCESS");
        TaskData task = task(completed);
        fixture.assertProcessResult(task);
        TaskAttempt attempt = new TaskAttemptRepository(fixture.jdbc.getDataSource()).find(task.getId(), 1).orElseThrow();
        assertTrue(result(task).path("finishedAt").asLong() > attempt.getDispatchedTime().plusSeconds(3).toEpochMilli());
        assertTrue(attempt.getLeaseRenewSeq() >= 3);
        assertEquals("SUCCESS", attempt.getStatus().name());
        assertEquals(1, task.getLastFencingToken());
        fixture.evidence("RUNNING Handler renews repeatedly past initial expiry over real Netty and MySQL",
                Map.of("run", completed.getId(), "token", attempt.getFencingToken(),
                        "leaseExpireAt", attempt.getLeaseExpireAt().toString(), "status", task.getStatus(),
                        "renewSeq", attempt.getLeaseRenewSeq()));
    }

    @Test
    @Order(10)
    void broadcastAndWorkflowRenewEachLogicalTaskIndependently() throws Exception {
        TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        RunData broadcast = fixture.completed(fixture.trigger(Map.of("executionMode", "BROADCAST",
                "parameters", Map.of("durationMillis", 2000))), "SUCCESS");
        assertEquals(3, broadcast.getJobs().get(0).getTasks().size());
        for (TaskData child : broadcast.getJobs().get(0).getTasks()) {
            assertTrue(attempts.find(child.getId(), 1).orElseThrow().getLeaseRenewSeq() >= 1);
        }
        RunData workflow = fixture.workflow(List.of("a", "b"),
                List.of(edge("start", "a"), edge("a", "b"), edge("b", "end")), false, 1600);
        for (String node : List.of("a", "b")) {
            assertTrue(attempts.find(nodeTask(workflow, node).getId(), 1).orElseThrow().getLeaseRenewSeq() >= 1);
        }
        fixture.evidence("Broadcast targets and serial DAG nodes renew independently without duplicate progression",
                Map.of("broadcast", broadcast.getId(), "workflow", workflow.getId()));
    }

    @Test
    @Order(14)
    void heartbeatAndReconnectCannotReviveAnExpiredAttempt() throws Exception {
        String gate = "p3-m2-expired";
        Child worker = fixture.worker("worker-A");
        String run = fixture.fire(fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                "parameters", Map.of("gate", gate))));
        try {
            fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(run)).getStatus()), "Handler must start");
            TaskData task = task(fixture.store.getRun(run));
            TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
            fixture.jdbc.update("UPDATE ast_task_attempts SET lease_expire_at_ms=dispatched_at_ms+1 WHERE task_id=?", task.getId());
            TaskAttempt attempt = attempts.find(task.getId(), 1).orElseThrow();
            Map<String, Object> request = Map.of("command", "renew", "jobId", task.getJobId(),
                    "taskId", task.getId(), "executionId", task.getExecutionId(), "attemptNo", 1,
                    "fencingToken", attempt.getFencingToken().toString(), "renewSeq", attempt.getLeaseRenewSeq() + 1,
                    "rpcPort", fixture.workerPort(worker.id, fixture.store.getRun(run).getBrokerId()));
            assertEquals("REJECTED", fixture.control(worker, request).path("disposition").asText());
            assertEquals(2, fixture.control(worker, Map.of("command", "status")).path("registered").asInt(),
                    "Node heartbeats and registration do not grant an execution lease");
            fixture.control(worker, Map.of("command", "disconnect"));
            fixture.await(() -> fixture.control(worker, Map.of("command", "status")).path("registered").asInt() == 2
                    && "DEAD".equals(task(fixture.store.getRun(run)).getStatus()), "Reconnect cannot revive expired ownership");
            assertEquals("REJECTED", fixture.control(worker, request).path("disposition").asText());
            assertEquals(attempt.getLeaseRenewSeq(), attempts.find(task.getId(), 1).orElseThrow().getLeaseRenewSeq());
            assertEquals(1, attempts.listByTask(task.getId()).size());
            assertEquals("DEAD", task(fixture.store.getRun(run)).getStatus());
            assertEquals("LOST", attempts.find(task.getId(), 1).orElseThrow().getStatus().name());
            fixture.evidence("Heartbeat and re-registration do not revive an expired or UNKNOWN execution",
                    Map.of("run", run, "executionId", task.getExecutionId()));
        } finally {
            fixture.release(gate);
        }
    }

    @Test
    @Order(15)
    void killedWorkerRecoversOnlyAfterLeaseExpiresOnAnotherWorker() throws Exception {
        String run = fixture.fire(fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                "parameters", Map.of("gate", "worker-kill", "gateAttempt", 1))));
        fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(run)).getStatus()), "First Handler starts");
        TaskData first = task(fixture.store.getRun(run));
        Child victim = fixture.worker(first.getWorkerId());
        TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
        TaskAttempt grant = attempts.find(first.getId(), 1).orElseThrow();
        long oldPid = victim.process.pid();
        victim.process.destroyForcibly();
        assertTrue(victim.process.waitFor(10, TimeUnit.SECONDS));
        fixture.await(() -> "UNKNOWN".equals(task(fixture.store.getRun(run)).getStatus()), "Disconnect is uncertainty first");
        long databaseNow = fixture.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
        assertTrue(databaseNow < grant.getLeaseExpireAt().toEpochMilli(), "UNKNOWN must precede original expiry");
        assertEquals(1, attempts.listByTask(first.getId()).size());
        RunData recovered = fixture.waitRun(run, "SUCCESS");
        List<TaskAttempt> history = attempts.listByTask(first.getId());
        assertEquals(List.of("LOST", "SUCCESS"), history.stream().map(value -> value.getStatus().name()).toList());
        assertFalse(history.get(0).getFinishedTime().isBefore(history.get(0).getLeaseExpireAt()));
        assertEquals(first.getExecutionId(), task(recovered).getExecutionId());
        assertEquals(2, task(recovered).getCurrentAttemptNo());
        assertNotEquals(first.getWorkerId(), task(recovered).getWorkerId());
        assertEquals(3L, history.get(1).getFencingToken());
        fixture.restartWorker(victim);
        fixture.registered();
        fixture.evidence("Killed Worker: UNKNOWN before expiry, then LOST and new Attempt on surviving Worker",
                Map.of("run", run, "executionId", first.getExecutionId(), "killedPid", oldPid,
                        "replacementPid", fixture.worker(victim.id).process.pid()));
    }

    @Test
    @Order(16)
    void networkPartitionAllowsRecoveryWhileOldHandlerStillRunsAndRejectsItsResult() throws Exception {
        String gate = "partition-overlap";
        String run = fixture.fire(fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                "parameters", Map.of("gate", gate, "gateAttempt", 1, "ignoreInterrupt", true))));
        String excludedWorker = null;
        try {
            assertEquals("ROUND_ROBIN", Json.read(fixture.store.getRun(run).getConfiguration(), JsonNode.class)
                    .path("dispatch").path("loadBalanceType").asText());
            fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(run)).getStatus()), "First Handler starts");
            TaskData first = task(fixture.store.getRun(run));
            Child original = fixture.worker(first.getWorkerId());
            fixture.await(() -> fixture.calls(original, first.getId()) == 1,
                    "The original Handler must actually enter before the connection is closed");
            excludedWorker = original.id;
            assertEquals(204, fixture.request(fixture.broker(fixture.store.getRun(run).getBrokerId()), "POST",
                    "/workers/" + original.id + "/disable", null).statusCode());
            FrameFaultProxy ownerProxy = fixture.proxy(original.id, fixture.store.getRun(run).getBrokerId());
            ownerProxy.setDropPredicate(frame -> frame.getDirection() == FrameFaultProxy.Direction.WORKER_TO_BROKER
                    && frame.getType() == MessageType.REGISTER);
            try {
                // Keep a new node registration from hiding the closed execution connection from maintenance.
                fixture.control(original, Map.of("command", "disconnect"));
                fixture.await(() -> "UNKNOWN".equals(task(fixture.store.getRun(run)).getStatus()), "Wait for original connection loss");
            } finally {
                ownerProxy.setDropPredicate(frame -> false);
            }
            assertEquals(1, first.getCurrentAttemptNo());
            RunData recovered = fixture.waitRun(run, "SUCCESS");
            assertNotEquals(first.getWorkerId(), task(recovered).getWorkerId(),
                    "The replacement must use an available Worker rather than queue behind the residual Handler");
            fixture.await(() -> fixture.control(original, Map.of("command", "status")).path("registered").asInt() == 2,
                    "Old process reconnects as a node");
            assertEquals(1, fixture.control(original, Map.of("command", "status")).path("active").asInt(),
                    "Lease revocation does not terminate the residual business call");
            String before = Json.write(fixture.store.getRun(run));
            JsonNode rejected = fixture.control(original, Map.of("command", "stale-success", "taskId", first.getId(),
                    "attemptNo", 1, "rpcPort", fixture.workerPort(original.id, recovered.getBrokerId())));
            assertFalse(rejected.path("accepted").asBoolean());
            assertEquals("STALE_ATTEMPT", rejected.path("rejectionCode").asText());
            assertEquals(before, Json.write(fixture.store.getRun(run)));
            assertEquals(List.of("LOST", "SUCCESS"), new TaskAttemptRepository(fixture.jdbc.getDataSource())
                    .listByTask(first.getId()).stream().map(value -> value.getStatus().name()).toList());
            fixture.evidence("Disconnected old Handler overlaps retry; stale result rejected after node reconnect",
                    Map.of("run", run, "oldWorker", first.getWorkerId(), "newWorker", task(recovered).getWorkerId()));
        } finally {
            fixture.release(gate);
            if (excludedWorker != null) {
                assertEquals(204, fixture.request(fixture.broker(fixture.store.getRun(run).getBrokerId()), "POST",
                        "/workers/" + excludedWorker + "/enable", null).statusCode());
            }
        }
    }

    @Test
    @Order(17)
    void repeatedLostAttemptsConsumeFiniteBudgetAndSettleDead() throws Exception {
        String gate = "repeated-loss";
        String run = fixture.fire(fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                "parameters", Map.of("gate", gate, "gateByAttempt", true))));
        try {
            for (int number : List.of(1, 2)) {
                fixture.await(() -> {
                    TaskData current = task(fixture.store.getRun(run));
                    return current.getCurrentAttemptNo() == number && "RUNNING".equals(current.getStatus());
                }, "Attempt " + number + " must start");
                Child original = fixture.worker(task(fixture.store.getRun(run)).getWorkerId());
                fixture.control(original, Map.of("command", "disconnect"));
                fixture.await(() -> "UNKNOWN".equals(task(fixture.store.getRun(run)).getStatus()), "Lost connection before lease expiry");
                fixture.release(gate + ":" + number);
            }
            RunData dead = fixture.waitRun(run, "FAILED");
            TaskData logical = task(dead);
            assertEquals("DEAD", logical.getStatus());
            assertEquals(1, logical.getRetryCount());
            assertEquals(2, logical.getCurrentAttemptNo());
            assertEquals(List.of("LOST", "LOST"), new TaskAttemptRepository(fixture.jdbc.getDataSource())
                    .listByTask(logical.getId()).stream().map(value -> value.getStatus().name()).toList());
            fixture.evidence("Repeated lease loss exhausts bounded retry and preserves both LOST records", Map.of("run", run));
        } finally {
            fixture.release(gate + ":1");
            fixture.release(gate + ":2");
        }
    }

    @Test
    @Order(18)
    void broadcastRecoversOnlyLostTargetAndLeavesSuccessfulTargetsUntouched() throws Exception {
        String gate = "broadcast-lease-loss";
        String run = fixture.fire(fixture.trigger(Map.of("executionMode", "BROADCAST",
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 500),
                "parameters", Map.of("gate", gate, "gateWorker", "worker-A", "gateAttempt", 1))));
        try {
            fixture.await(() -> {
                List<TaskData> targets = fixture.store.getRun(run).getJobs().get(0).getTasks();
                return targets.size() == 3 && targets.stream().filter(value -> "SUCCESS".equals(value.getStatus())).count() == 2
                        && targets.stream().anyMatch(value -> "worker-A".equals(value.getTargetWorkerId()) && "RUNNING".equals(value.getStatus()));
            }, "Two broadcast targets finish while A remains running");
            TaskData target = fixture.store.getRun(run).getJobs().get(0).getTasks().stream()
                    .filter(value -> "worker-A".equals(value.getTargetWorkerId())).findFirst().orElseThrow();
            fixture.rejectWrongToken(run, target);
            fixture.control(fixture.worker("worker-A"), Map.of("command", "disconnect"));
            TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
            fixture.await(() -> attempts.find(target.getId(), 1).orElseThrow().getStatus().name().equals("LOST"),
                    "Only disconnected broadcast target loses its lease");
            fixture.release(gate);
            RunData recovered = fixture.waitRun(run, "SUCCESS");
            for (TaskData child : recovered.getJobs().get(0).getTasks()) {
                List<TaskAttempt> history = attempts.listByTask(child.getId());
                assertEquals(child.getTargetWorkerId(), child.getWorkerId());
                assertEquals(child.getTargetWorkerId().equals("worker-A") ? List.of("LOST", "SUCCESS") : List.of("SUCCESS"),
                        history.stream().map(value -> value.getStatus().name()).toList());
            }
            assertEquals(3, recovered.getJobs().get(0).getTasks().stream().map(TaskData::getExecutionId).distinct().count());
            fixture.evidence("Broadcast recovers one fixed target and preserves successful target histories", Map.of("run", run));
        } finally {
            fixture.release(gate);
        }
    }

    @Test
    @Order(19)
    void workflowLostNodeDoesNotReleaseDiamondSuccessorsUntilLogicalSuccess() throws Exception {
        String gate = "workflow-lease-loss";
        String flow = fixture.json(fixture.a, "POST", "/workflows", Map.of("name", "lease-diamond")).path("id").asText();
        List<Map<String, Object>> nodes = new ArrayList<>();
        nodes.add(Map.of("nodeKey", "start", "type", "START"));
        for (String node : List.of("a", "b", "c", "d")) {
            Map<String, Object> executor = new HashMap<>();
            executor.put("applicationName", "phase1-e2e");
            executor.put("executorName", "execute");
            executor.put("parameters", Map.of());
            executor.put("dispatch", appoint(node.equals("c") ? "worker-B" : "worker-A"));
            if (node.equals("a")) {
                executor.put("parameters", Map.of("gate", gate, "gateAttempt", 1));
                executor.put("retry", Map.of("maxRetry", 1, "retryIntervalMillis", 1000));
            }
            nodes.add(Map.of("nodeKey", node, "type", "EXECUTOR", "executor", executor));
        }
        nodes.add(Map.of("nodeKey", "end", "type", "END"));
        fixture.json(fixture.a, "PUT", "/workflows/" + flow + "/draft", Map.of("nodes", nodes, "edges",
                List.of(edge("start", "a"), edge("a", "b"), edge("a", "c"), edge("b", "d"), edge("c", "d"), edge("d", "end"))));
        fixture.json(fixture.a, "POST", "/workflows/" + flow + "/publish", null);
        String run = fixture.fire(fixture.trigger(Map.of("targetType", "WORKFLOW", "workflowId", flow, "workflowRevision", 1)));
        try {
            fixture.await(() -> "RUNNING".equals(nodeTask(fixture.store.getRun(run), "a").getStatus()), "Root business node starts");
            TaskData first = nodeTask(fixture.store.getRun(run), "a");
            fixture.rejectWrongToken(run, first);
            fixture.control(fixture.worker("worker-A"), Map.of("command", "disconnect"));
            TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
            fixture.await(() -> attempts.find(first.getId(), 1).orElseThrow().getStatus().name().equals("LOST"), "Root Attempt lost");
            RunData waiting = fixture.store.getRun(run);
            assertEquals("RETRY_WAIT", nodeTask(waiting, "a").getStatus());
            assertTrue(waiting.getJobs().stream().filter(job -> List.of("b", "c", "d").contains(job.getNodeKey()))
                    .allMatch(job -> job.getTasks().isEmpty()));
            fixture.release(gate);
            RunData recovered = fixture.waitRun(run, "SUCCESS");
            for (String node : List.of("a", "b", "c", "d")) {
                JobData job = recovered.getJobs().stream().filter(value -> node.equals(value.getNodeKey())).findFirst().orElseThrow();
                assertEquals(1, job.getTasks().size());
                assertEquals(node.equals("a") ? 2 : 1, attempts.listByTask(job.getTasks().get(0).getId()).size());
            }
            assertEquals(first.getExecutionId(), nodeTask(recovered, "a").getExecutionId());
            fixture.evidence("LOST DAG node retries before releasing diamond successors exactly once", Map.of("run", run));
        } finally {
            fixture.release(gate);
        }
    }

    @Test
    @Order(20)
    void sameBrokerIdentityRestartRecoversItsExpiredAttemptWithoutChangingOwnership() throws Exception {
        String gate = "broker-restart-lease-loss";
        String run = fixture.fire(fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                "retry", Map.of("maxRetry", 3, "retryIntervalMillis", 1500),
                "parameters", Map.of("gate", gate, "gateAttempt", 1))));
        try {
            fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(run)).getStatus()), "Root Attempt starts");
            RunData before = fixture.store.getRun(run);
            TaskData first = task(before);
            List<String> ownership = fixture.buckets.buckets().stream().map(value -> value.getId() + ":" + value.getOwnerBrokerId()).toList();
            Child previous = fixture.broker(before.getBrokerId());
            previous.process.destroyForcibly();
            assertTrue(previous.process.waitFor(10, TimeUnit.SECONDS));
            Child restarted = fixture.launchBroker(previous.id, previous.http, previous.rpc);
            if (previous.id.equals("A")) {
                fixture.a = restarted;
            } else {
                fixture.b = restarted;
            }
            fixture.ready(restarted);
            fixture.registered();
            // Process readiness does not imply that the new session has recovered all owned grants.
            fixture.awaitCurrentBrokerBuckets(restarted);
            TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
            fixture.await(() -> attempts.find(first.getId(), 1).orElseThrow().getStatus().name().equals("LOST"), "Restarted owner revokes expired original Attempt");
            fixture.release(gate);
            RunData recovered = fixture.waitRun(run, "SUCCESS");
            assertEquals(before.getBrokerId(), recovered.getBrokerId());
            assertEquals(first.getExecutionId(), task(recovered).getExecutionId());
            assertEquals(ownership, fixture.buckets.buckets().stream().map(value -> value.getId() + ":" + value.getOwnerBrokerId()).toList());
            assertEquals(2, attempts.listByTask(first.getId()).size());
            fixture.evidence("Stable-ID Broker restart recovers original lease without Bucket failover",
                    Map.of("run", run, "oldPid", previous.process.pid(), "newPid", restarted.process.pid()));
        } finally {
            fixture.release(gate);
        }
    }

    @Test
    @Order(21)
    void tokenOnlyMismatchCannotAdvanceFixedDelayFeedbackOrAnyLifecycleState() throws Exception {
        String gate = "fenced-fixed-delay";
        String trigger = fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                "schedule", Map.of("type", "FIXED_DELAY", "intervalMillis", 600000),
                "parameters", Map.of("gate", gate)));
        try {
            fixture.await(() -> fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=? AND status='RUNNING'",
                    Integer.class, trigger) == 1, "One scheduled Fixed Delay run must enter its Handler");
            String run = fixture.jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=? AND status='RUNNING'", String.class, trigger);
            TaskData current = task(fixture.store.getRun(run));
            var scheduleBefore = fixture.jdbc.queryForList("SELECT * FROM ast_schedules WHERE trigger_id=?", trigger);
            var occurrencesBefore = fixture.jdbc.queryForList("SELECT o.* FROM ast_occurrences o JOIN ast_schedules s ON s.id=o.schedule_id WHERE s.trigger_id=? ORDER BY o.id", trigger);
            fixture.rejectWrongToken(run, current);
            assertEquals(scheduleBefore, fixture.jdbc.queryForList("SELECT * FROM ast_schedules WHERE trigger_id=?", trigger));
            assertEquals(occurrencesBefore, fixture.jdbc.queryForList("SELECT o.* FROM ast_occurrences o JOIN ast_schedules s ON s.id=o.schedule_id WHERE s.trigger_id=? ORDER BY o.id", trigger));
            assertEquals(Boolean.FALSE, fixture.jdbc.queryForObject("SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run));
            fixture.release(gate);
            fixture.waitRun(run, "SUCCESS");
            fixture.await(() -> Boolean.TRUE.equals(fixture.jdbc.queryForObject(
                    "SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run)),
                    "First completion feedback must be consumed before disabling the schedule");
            fixture.disable(trigger);
            assertEquals(Boolean.TRUE, fixture.jdbc.queryForObject("SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?", Boolean.class, run));
            fixture.evidence("Wrong token under a valid current lease cannot alter Task/Attempt/Run or Fixed Delay feedback",
                    Map.of("run", run, "trigger", trigger));
        } finally {
            fixture.release(gate);
            fixture.disable(trigger);
        }
    }

    @Test
    @Order(22)
    void heartbeatOfflineDoesNotRevokeRunningLeaseAcrossBothBrokers() throws Exception {
        String gate = "heartbeat-only-loss";
        Child original = fixture.worker("worker-A");
        Throwable primaryFailure = null;
        try {
            original.close();
            fixture.await(() -> fixture.jdbc.queryForObject(
                    "SELECT COUNT(*) FROM ast_worker_presence WHERE worker_id='worker-A' AND online=TRUE", Integer.class) == 0,
                    "Both Brokers must observe the former process close before starting its slow-heartbeat replacement");
            // Initial registration shares the heartbeat pulse. Keep it within the 30-second
            // readiness deadline while leaving a full 10-second offline window before heartbeat.
            fixture.restartWorker(original, 20000);
            fixture.registered();
            String trigger = fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                    "parameters", Map.of("gate", gate)));
            String run = fixture.fire(trigger);
            fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(run)).getStatus()), "Handler must start before heartbeat expiry");
            TaskData logical = task(fixture.store.getRun(run));
            TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
            TaskAttempt initial = attempts.find(logical.getId(), 1).orElseThrow();
            fixture.await(() -> fixture.jdbc.queryForObject(
                    "SELECT COUNT(*) FROM ast_worker_presence WHERE worker_id='worker-A' AND online=TRUE", Integer.class) == 0,
                    "Both Brokers mark only heartbeat presence offline");
            TaskAttempt renewed = attempts.find(logical.getId(), 1).orElseThrow();
            assertTrue(renewed.getLeaseRenewSeq() >= 3);
            assertTrue(renewed.getLeaseExpireAt().isAfter(initial.getLeaseExpireAt()));
            assertEquals(AttemptStatus.RUNNING, renewed.getStatus());
            assertEquals("RUNNING", fixture.store.getRun(run).getStatus());
            assertEquals(1, attempts.listByTask(logical.getId()).size());
            RunData excluded = fixture.completed(trigger, "FAILED");
            assertEquals(0, task(excluded).getCurrentAttemptNo(), "Offline node must not receive new dispatches");
            fixture.release(gate);
            fixture.waitRun(run, "SUCCESS");
            fixture.control(fixture.worker("worker-A"), Map.of("command", "heartbeat"));
            fixture.await(() -> fixture.jdbc.queryForObject(
                    "SELECT COUNT(*) FROM ast_worker_presence WHERE worker_id='worker-A' AND online=TRUE", Integer.class) == 2,
                    "Heartbeats restore both presences on their existing connections");
            fixture.completed(trigger, "SUCCESS");
            fixture.evidence("Heartbeat OFFLINE only excludes new work; existing Attempt renews and completes on bound connection",
                    Map.of("run", run, "executionId", logical.getExecutionId(), "renewSeq", renewed.getLeaseRenewSeq()));
        } catch (Exception | AssertionError failure) {
            primaryFailure = failure;
            throw failure;
        } finally {
            try {
                AcceptanceCleanup.closeAll(List.of(() -> fixture.release(gate), () -> {
                    Child slow = fixture.worker("worker-A");
                    slow.close();
                    fixture.restartWorker(slow);
                    fixture.registered();
                }));
            } catch (Exception | AssertionError cleanupFailure) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    @Test
    @Order(23)
    void disconnectedCooperativeHandlerExitsButBrokerStillWaitsForLease() throws Exception {
        String gate = "cooperative-disconnect";
        String run = fixture.fire(fixture.trigger(Map.of("dispatch", Map.of("loadBalanceType", "ROUND_ROBIN"),
                "retry", Map.of("maxRetry", 1, "retryIntervalMillis", 200),
                "parameters", Map.of("gate", gate, "gateAttempt", 1))));
        try {
            fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(run)).getStatus()), "First Attempt starts");
            TaskData first = task(fixture.store.getRun(run));
            Child worker = fixture.worker(first.getWorkerId());
            fixture.await(() -> fixture.calls(worker, first.getId()) == 1, "Handler observes first dispatch");
            TaskAttemptRepository attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource());
            TaskAttempt grant = attempts.find(first.getId(), 1).orElseThrow();
            fixture.control(worker, Map.of("command", "disconnect"));
            fixture.await(() -> fixture.control(worker, Map.of("command", "status")).path("active").asInt() == 0,
                    "Cooperative Handler actually exits after original connection closes");
            long now = fixture.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
            assertTrue(now < grant.getLeaseExpireAt().toEpochMilli(), "Exit must be observed before lease recovery");
            assertEquals(1, attempts.listByTask(first.getId()).size(), "Local interrupt is not proof for immediate retry");
            RunData recovered = fixture.waitRun(run, "SUCCESS");
            assertEquals(List.of(AttemptStatus.LOST, AttemptStatus.SUCCESS), attempts.listByTask(first.getId())
                    .stream().map(TaskAttempt::getStatus).toList());
            assertEquals(first.getExecutionId(), task(recovered).getExecutionId());
            fixture.evidence("Cooperative disconnect stops local work without bypassing lease expiration before retry", Map.of("run", run));
        } finally {
            fixture.release(gate);
        }
    }

    static JsonNode businessSnapshot(RunData run) {
        JsonNode snapshot = Json.tree(run);
        for (JsonNode job : snapshot.path("jobs")) {
            for (JsonNode task : job.path("tasks")) {
                ((com.fasterxml.jackson.databind.node.ObjectNode) task).remove(List.of("version", "updatedTime"));
            }
        }
        return snapshot;
    }

    static JsonNode attemptBusinessSnapshot(TaskAttempt attempt) {
        var snapshot = (com.fasterxml.jackson.databind.node.ObjectNode) Json.tree(attempt);
        snapshot.remove(List.of("leaseExpireAt", "leaseRenewSeq", "updatedTime"));
        return snapshot;
    }

    static final class ExecutionSnapshot {
        final RunData run;
        final List<TaskAttempt> attempts;

        ExecutionSnapshot(RunData run, List<TaskAttempt> attempts) {
            this.run = run;
            this.attempts = attempts;
        }
    }

    static Map<String, Object> appoint(String worker) {
        return Map.of("loadBalanceType", "APPOINT", "workerId", worker);
    }

    private static Map<String, String> edge(String from, String to) {
        return Map.of("sourceNodeKey", from, "targetNodeKey", to);
    }

    static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    static TaskData task(RunData run, String taskId) {
        return run.getJobs().stream().flatMap(job -> job.getTasks().stream())
                .filter(value -> value.getId().equals(taskId)).findFirst().orElseThrow();
    }

    private static TaskData nodeTask(RunData run, String key) {
        return run.getJobs().stream().filter(job -> key.equals(job.getNodeKey())).findFirst().orElseThrow().getTasks().get(0);
    }

    static JsonNode result(TaskData task) {
        return Json.read(task.getResult(), JsonNode.class);
    }


}

