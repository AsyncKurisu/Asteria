package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.*;

/** P4-M2 fault checks run with real Broker and Worker child JVMs. */
class BrokerFencingE2ETest {
    @Test
    void lostMysqlIdentityConnectionPermanentlyFencesTheBroker() throws Exception {
        try (ClusterFixture fixture = new ClusterFixture(true, Duration.ofSeconds(30))) {
            String runId = fixture.fire(fixture.trigger(Map.of("dispatch", appoint("worker-A"),
                    "parameters", gate("identity-connection-loss", true))));
            TaskData task = running(fixture, runId);
            String brokerId = owner(fixture, runId);
            String key = fixture.control(fixture.broker(brokerId),
                    Map.of("command", "capture-ack", "taskId", task.getId())).path("key").asText();
            String lockName = "asteria:broker:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(brokerId.getBytes(StandardCharsets.UTF_8))).substring(0, 48);
            Long connectionId = fixture.jdbc.queryForObject("SELECT IS_USED_LOCK(?)", Long.class, lockName);
            assertNotNull(connectionId, "The test Broker must hold its real MySQL identity session");
            fixture.jdbc.execute("KILL CONNECTION " + connectionId);
            fixture.await(() -> fixture.request(fixture.broker(brokerId), "GET", "/health", null).statusCode() == 503,
                    "Loss of the MySQL identity session must close the Broker gate");
            var before = fixture.snapshot(runId, task.getId());
            String beforeRun = Json.write(before.run);
            String beforeAttempts = Json.write(before.attempts);
            String beforeFeedback = Json.write(fixture.jdbc.queryForMap("SELECT feedback_completed_at_ms,"
                    + "schedule_feedback_consumed FROM ast_runs WHERE id=?", runId));
            JsonNode oldEvent = fixture.control(fixture.broker(brokerId), Map.of("command", "apply", "key", key));
            assertEquals("REJECTED", oldEvent.path("disposition").asText());
            assertEquals("BROKER_FENCED", oldEvent.path("rejectionCode").asText());
            int runsBefore = fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?",
                    Integer.class, before.run.getTriggerId());
            var response = fixture.request(fixture.broker(brokerId), "POST",
                    "/triggers/" + before.run.getTriggerId() + "/fire", null);
            assertTrue(response.statusCode() == 409 || response.statusCode() == 503,
                    "A fenced Broker must refuse new root admission: " + response.statusCode());
            if (response.statusCode() == 409) {
                JsonNode body = Json.read(response.body(), JsonNode.class);
                assertTrue(body.has("valid"), response.body());
                assertFalse(body.path("valid").asBoolean(), response.body());
            }
            assertEquals(runsBefore, fixture.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=?",
                    Integer.class, before.run.getTriggerId()));
            fixture.evidence("Broker identity session lost", Map.of("brokerId", brokerId,
                    "workerStatus", fixture.control(fixture.worker(task.getWorkerId()), Map.of("command", "status")),
                    "admissionStatus", response.statusCode()));
            assertEquals(beforeRun, Json.write(fixture.snapshot(runId, task.getId()).run));
            assertEquals(beforeAttempts, Json.write(fixture.snapshot(runId, task.getId()).attempts));
            assertEquals(beforeFeedback, Json.write(fixture.jdbc.queryForMap("SELECT feedback_completed_at_ms,"
                    + "schedule_feedback_consumed FROM ast_runs WHERE id=?", runId)));
            fixture.release("identity-connection-loss");
        }
    }

    @Test
    void brokerPauseBeyondBucketLeaseRejectsCapturedEventAfterNormalRenewal() throws Exception {
        try (ClusterFixture f = new ClusterFixture(true, Duration.ofSeconds(30))) {
            String run = f.fire(f.trigger(Map.of("dispatch", appoint("worker-A"),
                    "parameters", gate("broker-lease-pause", true))));
            TaskData task = running(f, run);
            String owner = owner(f, run);
            int bucket = f.store.getRun(run).getBucketId();
            long epoch = f.jdbc.queryForObject("SELECT epoch FROM ast_buckets WHERE id=?", Long.class, bucket);
            long originalExpiry = f.jdbc.queryForObject("SELECT lease_expire_at_ms FROM ast_buckets WHERE id=?", Long.class, bucket);
            f.await(() -> f.jdbc.queryForObject("SELECT lease_expire_at_ms FROM ast_buckets WHERE id=?", Long.class, bucket)
                    > originalExpiry, "Bucket lease must renew before the fault");
            assertEquals(epoch, f.jdbc.queryForObject("SELECT epoch FROM ast_buckets WHERE id=?", Long.class, bucket));
            String key = f.control(f.broker(owner), Map.of("command", "capture-ack", "taskId", task.getId()))
                    .path("key").asText();
            try (JvmPause pause = f.pause(f.broker(owner))) {
                long expiry = f.jdbc.queryForObject("SELECT lease_expire_at_ms FROM ast_buckets WHERE id=?", Long.class, bucket);
                f.await(() -> dbNow(f) > expiry, "Database Bucket lease must expire while the actual Broker JVM is paused");
                var beforeSnapshot = f.snapshot(run, task.getId());
                String before = Json.write(beforeSnapshot.run);
                String beforeAttempts = Json.write(beforeSnapshot.attempts);
                String beforeFeedback = Json.write(f.jdbc.queryForMap("SELECT feedback_completed_at_ms,"
                        + "schedule_feedback_consumed FROM ast_runs WHERE id=?", run));
                TaskAttempt attempt = beforeSnapshot.attempts.get(0);
                assertTrue(dbNow(f) < attempt.getLeaseExpireAt().toEpochMilli(),
                        "Execution Lease remains valid when the separate Bucket lease has expired");
                long renewSeq = attempt.getLeaseRenewSeq() + 1;
                pause.resume();
                JsonNode result = f.control(f.broker(owner), Map.of("command", "apply", "key", key));
                assertEquals("REJECTED", result.path("disposition").asText());
                assertEquals("BROKER_FENCED", result.path("rejectionCode").asText());
                JsonNode renewal = f.control(f.worker(task.getWorkerId()), Map.of("command", "renew",
                        "taskId", task.getId(), "jobId", task.getJobId(), "executionId", task.getExecutionId(),
                        "attemptNo", task.getCurrentAttemptNo(), "fencingToken", attempt.getFencingToken().toString(),
                        "renewSeq", renewSeq, "rpcPort", f.workerPort(task.getWorkerId(), owner)));
                assertEquals("REJECTED", renewal.path("disposition").asText());
                assertEquals("BROKER_FENCED", renewal.path("rejectionCode").asText());
                assertTrue(f.proxy(task.getWorkerId(), owner).snapshot().stream().anyMatch(frame ->
                        frame.getType() == MessageType.LEASE_RENEW_ACK && !frame.isDropped()
                        && frame.getRequestType() == MessageType.LEASE_RENEW
                        && frame.getRequestPayload() != null
                        && task.getId().equals(frame.getRequestPayload().path("taskId").asText())
                        && renewSeq == frame.getRequestPayload().path("renewSeq").asLong()
                        && "BROKER_FENCED".equals(frame.getPayload().path("rejectionCode").asText())));
                assertEquals(before, Json.write(f.snapshot(run, task.getId()).run));
                assertEquals(beforeAttempts, Json.write(f.snapshot(run, task.getId()).attempts));
                assertEquals(beforeFeedback, Json.write(f.jdbc.queryForMap("SELECT feedback_completed_at_ms,"
                        + "schedule_feedback_consumed FROM ast_runs WHERE id=?", run)));
                assertEquals(epoch, f.jdbc.queryForObject("SELECT epoch FROM ast_buckets WHERE id=?", Long.class, bucket));
            }
            f.release("broker-lease-pause");
        }
    }

    private static TaskData running(ClusterFixture fixture, String runId) throws Exception {
        try {
            fixture.await(() -> "RUNNING".equals(task(fixture.store.getRun(runId)).getStatus()), "Attempt must start");
            TaskData task = task(fixture.store.getRun(runId));
            fixture.await(() -> fixture.calls(fixture.worker(task.getWorkerId()), task.getId()) == 1,
                    "Worker must observe the attempt");
            return task;
        } catch (Exception | AssertionError failure) {
            try {
                RunData run = fixture.store.getRun(runId);
                TaskData current = task(run);
                fixture.evidence("Fencing precondition failure before fixture cleanup", Map.of(
                        "run", run,
                        "attempts", new dev.asteria.storage.TaskAttemptRepository(fixture.jdbc.getDataSource())
                                .listByTask(current.getId()),
                        "worker", fixture.control(fixture.worker("worker-A"), Map.of("command", "status")),
                        "brokerAFrames", fixture.proxy("worker-A", "A").snapshot(),
                        "brokerBFrames", fixture.proxy("worker-A", "B").snapshot()));
            } catch (Exception | AssertionError diagnosticFailure) {
                failure.addSuppressed(diagnosticFailure);
            }
            throw failure;
        }
    }

    private static TaskData task(RunData run) {
        return run.getJobs().get(0).getTasks().get(0);
    }

    private static String owner(ClusterFixture fixture, String runId) {
        return fixture.store.getRun(runId).getBrokerId();
    }

    private static long dbNow(ClusterFixture fixture) {
        return fixture.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
    }

    private static Map<String, Object> gate(String name, boolean ignoreInterrupt) {
        return Map.of("gate", name, "gateAttempt", 1, "ignoreInterrupt", ignoreInterrupt);
    }

    private static Map<String, Object> appoint(String worker) {
        return Map.of("loadBalanceType", "APPOINT", "workerId", worker);
    }
}
