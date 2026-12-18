package dev.asteria.test;

import dev.asteria.common.json.Json;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.TaskData;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** One schema per fault. Read audit rows only after the tested transactions have committed. */
final class DeliveryEvidence {
    private DeliveryEvidence() {
    }

    static long now(ClusterFixture fixture) {
        return fixture.jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class);
    }

    static void worker(ClusterFixture f, String scenario, TaskData task, long fault, long confirmed) throws IOException {
        String id = task.getId();
        long expiry = f.jdbc.queryForObject("SELECT lease_expire_at_ms FROM ast_task_attempts "
                + "WHERE task_id=? AND attempt_no=1 AND status='LOST'", Long.class, id);
        long lost = event(f, id, 1, "new_state='LOST'");
        long grant = event(f, id, 2, "old_state IS NULL");
        long started = event(f, id, 2, "new_state='RUNNING'");
        long success = event(f, id, 2, "new_state='SUCCESS'");
        assertEquals("SUCCESS", f.jdbc.queryForObject("SELECT status FROM ast_tasks WHERE id=?", String.class, id));
        timeline(f, scenario, task, confirmed, List.of(fault, expiry, lost, grant, started, success));
    }

    static void broker(ClusterFixture f, BucketData prior, TaskData task, long fault, long confirmed) throws IOException {
        var claim = f.jdbc.queryForMap("SELECT old_expire_at_ms,statement_at_ms,new_epoch FROM test_ha_bucket_events "
                + "WHERE bucket_id=? AND old_epoch=? AND new_epoch>old_epoch AND old_owner<>new_owner "
                + "AND new_state='RECOVERING'", prior.getId(), prior.getEpoch());
        long expiry = ((Number) claim.get("old_expire_at_ms")).longValue();
        long claimed = ((Number) claim.get("statement_at_ms")).longValue();
        long active = f.jdbc.queryForObject("SELECT statement_at_ms FROM test_ha_bucket_events WHERE bucket_id=? "
                + "AND new_epoch=? AND old_state='RECOVERING' AND new_state='ACTIVE'", Long.class,
                prior.getId(), claim.get("new_epoch"));
        long dispatched = event(f, task.getId(), 1, "old_state IS NULL");
        assertEquals(claim.get("new_epoch").toString(), f.jdbc.queryForObject(
                "SELECT authorizing_bucket_epoch FROM ast_task_attempts WHERE task_id=?", String.class, task.getId()));
        timeline(f, "broker-kill", task, confirmed, List.of(fault, expiry, claimed, active, dispatched));
    }

    private static long event(ClusterFixture f, String task, int attempt, String condition) {
        return f.jdbc.queryForObject("SELECT statement_at_ms FROM test_ha_attempt_events WHERE task_id=? "
                + "AND attempt_no=? AND " + condition, Long.class, task, attempt);
    }

    private static void timeline(ClusterFixture f, String name, TaskData task, long confirmed, List<Long> times)
            throws IOException {
        assertTrue(times.get(0) <= confirmed && confirmed < times.get(1), times::toString);
        for (int i = 1; i < times.size(); i++) {
            assertTrue(times.get(i) >= times.get(i - 1), times::toString);
        }
        write(f, name, Map.of("scenario", name, "timesMs", times, "faultConfirmedMs", confirmed,
                "task", task.getId(), "execution", task.getExecutionId(), "schema", f.schema,
                "executionLeaseMs", f.executionLease.toMillis(), "bucketCount", 64));
    }

    static void zero(ClusterFixture f, String metric, String probe, int actual) throws IOException {
        write(f, metric + "-" + probe, Map.of("metric", metric, "probe", probe, "value", actual, "schema", f.schema));
        assertEquals(0, actual, metric);
    }

    private static void write(ClusterFixture f, String name, Object value) throws IOException {
        Path directory = Path.of("target", "phase6-faults", BrokerHaMetrics.RUN_ID, f.schema);
        Files.createDirectories(directory);
        Files.writeString(directory.resolve(name + ".json"), Json.write(value), StandardOpenOption.CREATE_NEW);
    }
}
