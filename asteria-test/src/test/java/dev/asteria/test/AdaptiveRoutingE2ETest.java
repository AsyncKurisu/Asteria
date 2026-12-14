package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.protocol.MessageType;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.TaskData;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static dev.asteria.test.Phase1E2ETest.task;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks per-connection snapshots across two Broker JVMs and three real Worker JVMs. */
class AdaptiveRoutingE2ETest {
    @Test
    void brokerLocalScoresDivergeAndWorkerRestartClearsItsSamples() throws Exception {
        try (ClusterFixture fixture = new ClusterFixture(true, 3000, 3000, Duration.ofSeconds(30), 2, false, 64)) {
            assertEquals(204, fixture.request(fixture.a, "POST", "/workers/worker-C/disable", null).statusCode());
            String warmA = appointed(fixture, "A", "worker-A", 120);
            String warmB = appointed(fixture, "A", "worker-B", 0);
            String slowB = appointed(fixture, "B", "worker-B", 1500);
            String adaptiveA = adaptive(fixture, "A");
            String adaptiveB = adaptive(fixture, "B");
            for (int count = 0; count < 5; count++) {
                assertDispatch(fixture, warmA, "A", "worker-A");
                assertDispatch(fixture, warmB, "A", "worker-B");
            }
            FrameFaultProxy mediumA = fixture.proxy("worker-A", "A");
            FrameFaultProxy mediumB = fixture.proxy("worker-A", "B");
            FrameFaultProxy fastA = fixture.proxy("worker-B", "A");
            FrameFaultProxy fastB = fixture.proxy("worker-B", "B");
            for (FrameFaultProxy proxy : List.of(mediumA, mediumB, fastA, fastB)) {
                fixture.await(() -> latestAccepted(proxy, frame -> readySample(frame, 5)) != null,
                        "Each Broker must accept a real idle Worker heartbeat with five completed samples");
            }

            fastA.setDropPredicate(frame -> frame.getType() == MessageType.HEARTBEAT
                    && !readySample(frame, 5));
            try {
                assertDispatch(fixture, slowB, "B", "worker-B");
                fixture.await(() -> latestAccepted(fastB, frame -> readySample(frame, 6)) != null
                                && fastA.snapshot().stream().anyMatch(frame -> frame.getType() == MessageType.HEARTBEAT
                                && frame.isDropped() && readySample(frame, 6)),
                        "The warm update must reach Broker B and be withheld from Broker A");
                var old = latestAccepted(fastA, frame -> true);
                var changed = latestAccepted(fastB, frame -> readySample(frame, 6));
                var competingA = latestAccepted(mediumA, frame -> readySample(frame, 5));
                var competingB = latestAccepted(mediumB, frame -> readySample(frame, 5));
                assertTrue(readySample(old, 5), "Broker A can only accept the old idle metrics during the hold");
                assertTrue(System.nanoTime() - old.getObservedAtNanos() < TimeUnit.SECONDS.toNanos(8),
                        "The older local snapshot needs to be fresh for the two scores to differ");
                assertTrue(latency(old) < latency(competingA), "Broker A still sees the faster Worker B");
                assertTrue(latency(changed) > latency(competingB), "Broker B now sees the slower Worker B");

                TaskData selectedAtA = assertDispatch(fixture, adaptiveA, "A", "worker-B");
                var dispatchAtA = dispatch(fastA, selectedAtA);
                assertEquals(old.getConnectionId(), dispatchAtA.getConnectionId());
                assertTrue(dispatchAtA.getObservedAtNanos() - old.getObservedAtNanos() < TimeUnit.SECONDS.toNanos(9),
                        "The observed dispatch must precede the old metric snapshot's freshness boundary");
                TaskData selectedAtB = assertDispatch(fixture, adaptiveB, "B", "worker-A");
                assertTrue(dispatch(mediumB, selectedAtB).getObservedAtNanos() - changed.getObservedAtNanos()
                        < TimeUnit.SECONDS.toNanos(9),
                        "The opposing dispatch must occur within the updated metric's freshness interval");
            } finally {
                fastA.setDropPredicate(frame -> false);
            }

            var previousA = latestAccepted(fastA, frame -> readySample(frame, 5));
            fastA.closeConnections();
            fixture.await(() -> latestAccepted(fastA, frame -> frame.getConnectionId() > previousA.getConnectionId()
                            && count(frame) >= 7) != null && latestAccepted(fastB, frame -> count(frame) >= 7) != null,
                    "The same process must freshly publish its history after reconnecting to Broker A");
            var reconnectedA = latestAccepted(fastA, frame -> count(frame) >= 7);
            var previousB = latestAccepted(fastB, frame -> count(frame) >= 7);
            var original = fixture.worker("worker-B");
            original.close();
            fixture.restartWorker(original);
            var replacement = fixture.worker("worker-B");
            assertNotEquals(original.process.pid(), replacement.process.pid());
            fixture.registered();
            fixture.await(() -> latestAccepted(fastA, frame -> frame.getConnectionId() > reconnectedA.getConnectionId()
                            && readySample(frame, 0)) != null
                            && latestAccepted(fastB, frame -> frame.getConnectionId() > previousB.getConnectionId()
                            && readySample(frame, 0)) != null,
                    "The replacement JVM must publish an empty window on both registered connections");
            var coldA = latestAccepted(fastA, frame -> readySample(frame, 0));
            var coldB = latestAccepted(fastB, frame -> readySample(frame, 0));
            for (FrameFaultProxy.Frame cold : List.of(coldA, coldB)) {
                assertEquals(0, metrics(cold).path("failureCount").asInt(-1));
                assertTrue(metrics(cold).path("ewmaLatencyMillis").isMissingNode()
                        || metrics(cold).path("ewmaLatencyMillis").isNull());
            }
            assertDispatch(fixture, warmB, "A", "worker-B");
            fixture.await(() -> latestAccepted(fastA, frame -> frame.getConnectionId() == coldA.getConnectionId()
                            && readySample(frame, 1)) != null
                            && latestAccepted(fastB, frame -> frame.getConnectionId() == coldB.getConnectionId()
                            && readySample(frame, 1)) != null,
                    "A real completion in the replacement JVM must restart the sample count at one");
        }
    }

    private static String appointed(ClusterFixture fixture, String owner, String worker, int delay) throws Exception {
        return fixture.triggerOwned(owner, Map.of("dispatch", Map.of("loadBalanceType", "APPOINT", "workerId", worker),
                "parameters", Map.of("durationMillis", delay)));
    }

    private static String adaptive(ClusterFixture fixture, String owner) throws Exception {
        return fixture.triggerOwned(owner, Map.of("dispatch", Map.of("loadBalanceType", "ADAPTIVE")));
    }

    private static TaskData assertDispatch(ClusterFixture fixture, String trigger, String broker, String worker)
            throws Exception {
        var run = fixture.completed(trigger, "SUCCESS");
        assertEquals(broker, run.getBrokerId());
        var selected = task(run);
        assertEquals(worker, selected.getWorkerId());
        var attempts = new TaskAttemptRepository(fixture.jdbc.getDataSource()).listByTask(selected.getId());
        assertEquals(1, attempts.size());
        assertEquals(worker, attempts.get(0).getWorkerId());
        assertEquals("SUCCESS", attempts.get(0).getStatus().name());
        return selected;
    }

    private static FrameFaultProxy.Frame dispatch(FrameFaultProxy proxy, TaskData task) {
        return proxy.snapshot().stream().filter(frame -> frame.getType() == MessageType.DISPATCH_TASK
                        && !frame.isDropped() && task.getId().equals(frame.getPayload().path("taskId").asText()))
                .findFirst().orElseThrow();
    }

    private static JsonNode metrics(FrameFaultProxy.Frame heartbeat) {
        return heartbeat.getPayload().path("metrics");
    }

    private static int count(FrameFaultProxy.Frame heartbeat) {
        return metrics(heartbeat).path("sampleCount").asInt(-1);
    }

    private static double latency(FrameFaultProxy.Frame heartbeat) {
        return metrics(heartbeat).path("ewmaLatencyMillis").asDouble(Double.NaN);
    }

    private static boolean readySample(FrameFaultProxy.Frame heartbeat, int count) {
        var payload = heartbeat.getPayload();
        return count(heartbeat) == count && payload.path("activeCount").asInt(-1) == 0
                && payload.path("queuedCount").asInt(-1) == 0;
    }

    private static FrameFaultProxy.Frame latestAccepted(FrameFaultProxy proxy,
                                                        Predicate<FrameFaultProxy.Frame> predicate) {
        Set<String> acknowledgements = new HashSet<>();
        List<FrameFaultProxy.Frame> frames = proxy.snapshot();
        for (int index = frames.size() - 1; index >= 0; index--) {
            FrameFaultProxy.Frame frame = frames.get(index);
            if (frame.isDropped()) {
                continue;
            }
            String identity = frame.getConnectionId() + ":" + frame.getRequestId();
            if (frame.getType() == MessageType.HEARTBEAT_ACK && frame.getPayload().path("accepted").asBoolean()) {
                acknowledgements.add(identity);
            } else if (frame.getType() == MessageType.HEARTBEAT
                    && acknowledgements.contains(identity) && predicate.test(frame)) {
                return frame;
            }
        }
        return null;
    }
}
