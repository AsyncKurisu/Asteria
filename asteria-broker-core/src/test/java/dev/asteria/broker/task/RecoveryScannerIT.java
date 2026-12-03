package dev.asteria.broker.task;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.storage.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

class RecoveryScannerIT {
    private JdbcTaskStore store;
    private JdbcTemplate jdbc;
    private BucketActivity activity;
    private DriverManagerDataSource source;
    private JdbcTemplate admin;
    private String schema;
    private TestBrokerResources broker;

    @BeforeEach
    void database() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "real MySQL URL required");
        schema = "p3_m3_scan_" + UUID.randomUUID().toString().replace("-", "");
        DriverManagerDataSource adminSource = new DriverManagerDataSource(url,
                System.getenv("ASTERIA_TEST_MYSQL_USER"), System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
        admin = new JdbcTemplate(adminSource);
        admin.execute("CREATE DATABASE " + schema);
        String isolated = url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema);
        source = new DriverManagerDataSource(isolated,
                System.getenv("ASTERIA_TEST_MYSQL_USER"), System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
        Flyway.configure().dataSource(source).load().migrate();
        broker = new TestBrokerResources(source, "scanner", List.of("scanner"));
        jdbc = new JdbcTemplate(source);
        store = broker.newTaskStore(Duration.ofMillis(1));
        activity = new BucketActivity();
    }

    @AfterEach
    void dropOwnedSchema() {
        if (broker != null) {
            broker.close();
        }
        if (admin != null && schema != null) {
            admin.execute("DROP DATABASE IF EXISTS " + schema);
        }
    }

    @Test
    void boundedRecoveryDoesNotRequireAnOnlineWorkerAndReleasesBucketActivity() {
        TaskData first = expired();
        TaskData second = expired();
        try (RecoveryScanner scanner = new RecoveryScanner(store, activity, Duration.ofMillis(5), 1)) {
            AtomicBoolean permitted = new AtomicBoolean(false);
            scanner.permitWhile(permitted::get);
            assertEquals(0, scanner.runOnce());
            assertEquals("DISPATCHING", status(first));
            permitted.set(true);
            assertEquals(1, scanner.runOnce());
            assertEquals(1, scanner.runOnce());
            assertEquals(0, scanner.runOnce());
            assertEquals("RETRY_WAIT", status(first));
            assertEquals("RETRY_WAIT", status(second));
            for (int bucket = 0; bucket < 64; bucket++) {
                assertTrue(activity.isIdle(bucket));
            }
        }
    }

    @Test
    void currentOwnerCanRecoverDrainingBucketWhileOtherBrokerCannot() {
        TaskData task = expired();
        int bucket = jdbc.queryForObject("SELECT r.bucket_id FROM ast_runs r JOIN ast_jobs j ON j.run_id=r.id WHERE j.id=?",
                Integer.class, task.getJobId());
        jdbc.update("UPDATE ast_buckets SET state='DRAINING' WHERE id=?", bucket);
        try (TestBrokerResources otherBroker = new TestBrokerResources(source, "other", List.of("scanner"));
             RecoveryScanner other = new RecoveryScanner(otherBroker.newTaskStore(), activity,
                     Duration.ofMillis(5), 10);
             RecoveryScanner owner = new RecoveryScanner(store, activity, Duration.ofMillis(5), 10)) {
            assertEquals(0, other.runOnce());
            assertEquals(1, owner.runOnce());
            assertTrue(activity.isIdle(bucket));
            assertEquals("RETRY_WAIT", status(task));
        }
    }

    @Test
    void failingCandidateDoesNotBlockAnotherAndAlwaysReleasesActivity() {
        TaskData failing = expired();
        TaskData healthy = expired();
        jdbc.execute("CREATE TRIGGER reject_one_recovery BEFORE UPDATE ON ast_tasks FOR EACH ROW "
                + "BEGIN IF OLD.id='" + failing.getId() + "' THEN "
                + "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected recovery write failure'; END IF; END");
        try (RecoveryScanner scanner = new RecoveryScanner(store, activity, Duration.ofMillis(5), 10)) {
            assertEquals(1, scanner.runOnce());
            assertEquals("DISPATCHING", status(failing));
            assertEquals("RETRY_WAIT", status(healthy));
            for (int bucket = 0; bucket < 64; bucket++) {
                assertTrue(activity.isIdle(bucket));
            }
        }
    }

    @Test
    void scheduledLifecycleRecoversThenStops() throws Exception {
        TaskData task = expired();
        RecoveryScanner scanner = new RecoveryScanner(store, activity, Duration.ofMillis(5), 10);
        try {
            scanner.start();
            scanner.start();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!"RETRY_WAIT".equals(status(task)) && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals("RETRY_WAIT", status(task));
        } finally {
            scanner.close();
        }
        TaskData later = expired();
        assertEquals(0, scanner.runOnce());
        assertEquals("DISPATCHING", status(later));
    }

    private String status(TaskData task) {
        return jdbc.queryForObject("SELECT status FROM ast_tasks WHERE id=?", String.class, task.getId());
    }

    private TaskData expired() {
        Instant now = Instant.now();
        String id = store.createTrigger("scanner", now);
        store.saveDraft(id, "{\"retry\":{\"maxRetry\":2,\"retryIntervalMillis\":1000}}", now);
        store.publish(id, draft -> {}, now);
        store.setEnabled(id, true, now);
        TaskData task = store.createRun(id, now).getJobs().get(0).getTasks().get(0);
        int bucket = jdbc.queryForObject("SELECT r.bucket_id FROM ast_runs r JOIN ast_jobs j ON j.run_id=r.id WHERE j.id=?",
                Integer.class, task.getJobId());
        BucketWriteScope scope = broker.getAuthorization().currentScope(bucket).orElseThrow();
        assertTrue(store.applyTaskEvent(TaskEvent.local(TaskEvent.Type.PREPARE_DISPATCH,
                task, "absent-worker", now, null).withScope(scope)).isApplied());
        try {
            Thread.sleep(5);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        return task;
    }
}
