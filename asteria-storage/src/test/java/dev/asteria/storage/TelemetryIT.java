package dev.asteria.storage;

import dev.asteria.common.metrics.Telemetry;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TelemetryIT {
    static Telemetry metrics() {
        return Telemetry.open(true, "test", Map.of("asteria.metrics.enabled", "true",
                "asteria.metrics.port", "0", "asteria.observability.structured-logging-enabled", "true")::get);
    }

    static void assertCount(Telemetry metrics, String name, int expected) throws Exception {
        try (var in = URI.create("http://127.0.0.1:" + metrics.port() + "/metrics").toURL().openStream()) {
            String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            String prefix = "asteria_" + name + "_total{role=\"broker\"} ";
            String line = text.lines().filter(l -> l.startsWith(prefix)).findFirst().orElseThrow();
            assertEquals(expected, Double.parseDouble(line.substring(prefix.length())), name);
        }
    }

    @Test
    void rollbackAndRepeatedExpiryDoNotCreateObservations() throws Exception {
        try (var db = new FailoverTestSchema("22");
             var broker = new TestBrokerResources(db.source, "a", List.of("a"));
             var metrics = metrics()) {
            var store = new JdbcTaskStore(db.source, broker.getSession(), broker.getAuthorization(),
                    Duration.ofSeconds(30), true, 20, metrics);
            Instant now = Instant.now();
            String trigger = store.createTrigger("metrics", now);
            store.saveDraft(trigger, "{\"timeoutMillis\":0,\"retry\":{\"maxRetry\":1,\"retryIntervalMillis\":0}}", now);
            store.publish(trigger, ignored -> { }, now);
            store.setEnabled(trigger, true, now);
            var tx = new TransactionTemplate(new DataSourceTransactionManager(db.source));
            tx.executeWithoutResult(status -> {
                store.createRun(trigger, now, null);
                status.setRollbackOnly();
            });
            assertCount(metrics, "task_created_count", 0);
            TaskData task = store.createRun(trigger, now, null).getJobs().get(0).getTasks().get(0);
            assertTrue(TaskEvents.assign(store, task.getId(), "worker", now));
            assertTrue(TaskEvents.started(store, task.getId(), task.getJobId(), "worker", now));
            db.jdbc.update("UPDATE ast_task_attempts SET dispatched_at_ms=1,lease_expire_at_ms=2 WHERE task_id=?",
                    task.getId());
            var scope = store.runForTask(task.getId()).getScope();
            var expired = store.expiredAttempts(1).get(0).getEvent().withScope(scope);
            assertTrue(store.applyTaskEvent(expired).isApplied());
            assertFalse(store.applyTaskEvent(expired).isApplied());
            var claim = TaskEvent.local(TaskEvent.Type.PREPARE_RETRY, TaskEvents.snapshot(store, task.getId()),
                    "replacement", Instant.now(), null).withScope(scope);
            assertTrue(store.applyTaskEvent(claim).isApplied());
            assertFalse(store.applyTaskEvent(claim).isApplied());
            assertCount(metrics, "task_created_count", 1);
            assertCount(metrics, "task_completed", 0);
            assertCount(metrics, "attempt_started", 1);
            assertCount(metrics, "attempt_lost", 1);
            assertCount(metrics, "attempt_recovered", 1);
        }
    }

    @Test
    void committedTakeoverIsDistinctFromFencingAndNormalMigration() throws Exception {
        try (var db = new FailoverTestSchema("22");
             var a = new TestBrokerResources(db.source, "a", List.of("a"));
             var metrics = metrics()) {
            var store = new JdbcBucketStore(db.source);
            var repo = new JdbcBucketOwnershipRepository(db.source, Duration.ofSeconds(30),
                    Duration.ofSeconds(10), metrics);
            try (var b = store.openSession("b", "b")) {
                store.setFailoverReady(b, true);
                var old = a.getAuthorization().currentScope(0).orElseThrow();
                assertTrue(repo.renew(0, a.getSession(), old.getEpoch()).isApplied());
                db.expire(0);
                var expired = repo.getOwnership(0);
                assertTrue(repo.tryFailover(expired, b).isApplied());
                assertFalse(repo.tryFailover(expired, b).isApplied());
                assertFalse(repo.renew(0, a.getSession(), old.getEpoch()).isApplied());
                var guard = new BucketWriteGuard(db.source, a.getSession(), a.getAuthorization(), metrics);
                var tx = new TransactionTemplate(new DataSourceTransactionManager(db.source));
                assertThrows(BrokerFencedException.class,
                        () -> tx.executeWithoutResult(status -> guard.lock(old, false)));
                assertEquals("b", repo.getOwnership(0).getOwnerBrokerId());
                assertCount(metrics, "bucket_lease_renew_success", 1);
                assertCount(metrics, "bucket_lease_renew_failure", 1);
                assertCount(metrics, "bucket_failover_count", 1);
                assertCount(metrics, "bucket_rebalance_count", 0);
                assertCount(metrics, "stale_broker_write_rejected", 1);
            }
        }
    }
}
