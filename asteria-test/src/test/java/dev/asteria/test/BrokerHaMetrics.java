package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.annotation.JsonInclude;
import dev.asteria.storage.BucketData;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Disposable-schema HA evidence. Statement timestamps are visible after commit, never exact commit times. */
final class BrokerHaMetrics implements AutoCloseable {
    static final String RUN_ID = System.getProperty("asteria.ha.runId", UUID.randomUUID().toString());
    private static final String NOW = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)";
    private static final ObjectMapper EVIDENCE_JSON = new ObjectMapper().findAndRegisterModules()
            .setSerializationInclusion(JsonInclude.Include.ALWAYS);
    private final ClusterFixture fixture;
    private final String testName;
    private final List<String> scenarios;
    private final Path directory;
    private final List<Map<String, Object>> observations = new ArrayList<>();
    private final Map<String, Object> fault = new LinkedHashMap<>();
    private final Map<String, JsonNode> rejections = new LinkedHashMap<>();
    private final Map<String, Object> facts = new LinkedHashMap<>();
    private BucketData original;
    private String run;
    private String transfer;
    private boolean retryExpected;
    private String recoveryReason = "No logical execution was in flight in this empty-Bucket ownership scenario";
    private boolean takeoverExpected = true;
    private String noTakeoverReason;
    private boolean plannedHandoff;
    private Long claimObservedNanos;
    private Long activeObservedNanos;
    private Long recoveryObservedNanos;
    private boolean passed;
    private boolean closed;

    @FunctionalInterface
    interface Action {
        void run() throws Exception;
    }

    BrokerHaMetrics(ClusterFixture fixture, String testName, String... scenarios) throws Exception {
        this.fixture = fixture;
        this.testName = testName;
        this.scenarios = List.of(scenarios);
        directory = Path.of("target", "phase4-ha", RUN_ID, fixture.schema);
        Files.createDirectories(directory);
        installAudits(fixture.jdbc);
        fixture.haMetrics = this;
        write("lifecycle.json", Map.of("runId", RUN_ID, "schema", fixture.schema, "scenarios", this.scenarios,
                "testName", testName, "outcome", "RUNNING"));
    }

    BrokerHaMetrics bucket(BucketData before) {
        original = before;
        return this;
    }

    BrokerHaMetrics execution(String run, boolean retryExpected, String noRetryReason) {
        this.run = run;
        this.retryExpected = retryExpected;
        recoveryReason = noRetryReason;
        return this;
    }

    BrokerHaMetrics transfer(String transfer) {
        this.transfer = transfer;
        return this;
    }

    BrokerHaMetrics noTakeover(String reason) {
        takeoverExpected = false;
        noTakeoverReason = reason;
        return this;
    }

    BrokerHaMetrics plannedHandoff() {
        plannedHandoff = true;
        return this;
    }

    void fact(String name, Object value) {
        facts.put(name, value);
    }

    void fault(Action action) throws Exception {
        faultBeginning();
        try {
            action.run();
        } finally {
            faultAcknowledged();
        }
    }

    void faultBeginning() {
        fault.put("databaseBefore", sampleDatabase());
        fault.put("beginNanos", System.nanoTime());
        fault.put("beginUtc", Instant.now().toString());
    }

    void faultAcknowledged() throws Exception {
        fault.put("endNanos", System.nanoTime());
        fault.put("endUtc", Instant.now().toString());
        fault.put("databaseAfter", sampleDatabase());
        write("fault.json", fault);
        observe();
    }

    void rejected(String operation, JsonNode reply) {
        if (!"REJECTED".equals(reply.path("disposition").asText())) {
            throw new AssertionError("Expected an actual rejection for " + operation + ": " + reply);
        }
        JsonNode previous = rejections.putIfAbsent(operation, reply.deepCopy());
        if (previous != null && !previous.equals(reply)) {
            throw new AssertionError("A rejection operation identity was reused with a different result");
        }
    }

    /** Polling provides observer visibility bounds; its cadence is not a production latency guarantee. */
    void observe() {
        if (closed || original == null || fault.isEmpty()) {
            return;
        }
        long begin = System.nanoTime();
        try {
            List<Map<String, Object>> rows = fixture.jdbc.queryForList(
                    "SELECT * FROM test_ha_bucket_events WHERE bucket_id=? AND new_epoch>? ORDER BY id",
                    original.getId(), original.getEpoch());
            long end = System.nanoTime();
            if (!rows.isEmpty() && claimObservedNanos == null) {
                claimObservedNanos = end;
                observations.add(Map.of("kind", "new_grant_visible", "beginNanos", begin, "endNanos", end,
                        "observerUtc", Instant.now().toString(), "event", rows.get(0)));
            }
            if (activeObservedNanos == null) {
                List<Map<String, Object>> active = rows.stream().filter(row -> "RECOVERING".equals(row.get("old_state"))
                        && "ACTIVE".equals(row.get("new_state"))).toList();
                if (!active.isEmpty()) {
                    activeObservedNanos = end;
                    observations.add(Map.of("kind", "active_visible", "beginNanos", begin, "endNanos", end,
                            "observerUtc", Instant.now().toString(), "event", active.get(0)));
                }
            }
            if (retryExpected && run != null && recoveryObservedNanos == null) {
                List<Map<String, Object>> attempts = fixture.jdbc.queryForList("SELECT a.* FROM ast_task_attempts a "
                        + "JOIN ast_tasks t ON t.id=a.task_id JOIN ast_jobs j ON j.id=t.job_id "
                        + "WHERE j.run_id=? AND a.attempt_no>1 ORDER BY a.dispatched_at_ms", run);
                if (!attempts.isEmpty()) {
                    recoveryObservedNanos = System.nanoTime();
                    observations.add(Map.of("kind", "first_recovered_attempt_visible", "beginNanos", begin,
                            "endNanos", recoveryObservedNanos, "observerUtc", Instant.now().toString(), "attempt", attempts.get(0)));
                }
            }
        } catch (org.springframework.dao.DataAccessException unavailable) {
            if (!scenarios.contains("mysql-outage")) {
                throw unavailable;
            }
            // Owned MySQL outage is expected; retain missing visibility, never invent a database timestamp.
            if (observations.isEmpty() || !"database_unavailable".equals(observations.get(observations.size() - 1).get("kind"))) {
                observations.add(Map.of("kind", "database_unavailable", "beginNanos", begin,
                        "endNanos", System.nanoTime(), "error", unavailable.toString()));
            }
        }
    }

    void success() throws Exception {
        observe();
        Map<String, Object> raw = raw();
        write("raw.json", raw);
        for (String scenario : scenarios) {
            Map<String, Object> summary = summary(scenario, raw);
            summary.put("outcome", "PASS");
            write(scenario + ".json", summary);
        }
        passed = true;
    }

    private Map<String, Object> sampleDatabase() {
        Map<String, Object> sample = new LinkedHashMap<>();
        sample.put("observerBeforeNanos", System.nanoTime());
        try {
            sample.put("statementTimeMillis", fixture.jdbc.queryForObject("SELECT " + NOW, Long.class));
            sample.put("reason", null);
        } catch (org.springframework.dao.DataAccessException unavailable) {
            if (!scenarios.contains("mysql-outage")) {
                throw unavailable;
            }
            sample.put("statementTimeMillis", null);
            sample.put("reason", "Database unavailable during acknowledged owned-MySQL outage: "
                    + unavailable.getClass().getSimpleName());
        }
        sample.put("observerAfterNanos", System.nanoTime());
        return sample;
    }

    private Map<String, Object> raw() {
        Map<String, Object> raw = new LinkedHashMap<>();
        for (String table : List.of("test_ha_bucket_events", "test_ha_run_events", "test_ha_attempt_events",
                "test_ha_terminal_events", "ast_buckets", "ast_brokers", "ast_runs", "ast_jobs", "ast_tasks",
                "ast_task_attempts", "ast_occurrences", "ast_bucket_transfers")) {
            raw.put(table, fixture.jdbc.queryForList("SELECT * FROM " + table + " ORDER BY id"));
        }
        raw.put("fault", fault);
        raw.put("observations", observations);
        raw.put("rejections", rejections);
        raw.put("faultConditions", facts);
        raw.put("context", Map.of("runId", RUN_ID, "schema", fixture.schema, "testName", testName,
                "scenarios", scenarios));
        return raw;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> summary(String scenario, Map<String, Object> raw) {
        if (original == null || fault.isEmpty()) {
            throw new AssertionError("Missing tracked Bucket or actual fault injection");
        }
        List<Map<String, Object>> events = (List<Map<String, Object>>) raw.get("test_ha_bucket_events");
        List<Map<String, Object>> relevant = events.stream().filter(row -> number(row, "bucket_id") == original.getId()
                && number(row, "new_epoch") > original.getEpoch()).toList();
        Map<String, Object> claim = relevant.stream().filter(row -> number(row, "new_epoch") > number(row, "old_epoch"))
                .findFirst().orElse(null);
        Map<String, Object> active = relevant.stream().filter(row -> "RECOVERING".equals(row.get("old_state"))
                && "ACTIVE".equals(row.get("new_state"))).findFirst().orElse(null);
        if (takeoverExpected && (claim == null || claimObservedNanos == null
                || (!plannedHandoff && (active == null || activeObservedNanos == null)))) {
            throw new AssertionError("Required committed grant/ACTIVE evidence absent for " + scenario);
        }
        if (!takeoverExpected && claim != null) {
            throw new AssertionError("Unexpected takeover in " + scenario);
        }
        // Planned handoff changes the owner atomically and revokes the prior period; historical expiry overlap is legal.
        boolean expiryTakeover = claim != null && ("RECOVERING".equals(claim.get("new_state")))
                && !java.util.Objects.equals(claim.get("old_owner"), claim.get("new_owner"))
                && ("ACTIVE".equals(claim.get("old_state")) || "DRAINING".equals(claim.get("old_state"))
                || "RECOVERING".equals(claim.get("old_state")))
                && scenarios.stream().noneMatch(label -> label.equals("coordinator-crash"));
        for (Map<String, Object> event : events) {
            if (number(event, "new_epoch") < number(event, "old_epoch")) {
                throw new AssertionError("Bucket epoch rolled back: " + event);
            }
        }
        if (expiryTakeover && number(claim, "statement_at_ms") < number(claim, "old_expire_at_ms")) {
            throw new AssertionError("Takeover preceded the final actual old Bucket lease expiry: " + claim);
        }
        if (fixture.jdbc.queryForObject("SELECT COUNT(*) FROM (SELECT occurrence_id FROM ast_runs "
                + "WHERE occurrence_id IS NOT NULL GROUP BY occurrence_id HAVING COUNT(*)>1) duplicates", Integer.class) != 0) {
            throw new AssertionError("Duplicated logical Occurrence Run");
        }
        List<Map<String, Object>> terminal = (List<Map<String, Object>>) raw.get("test_ha_terminal_events");
        if (!terminal.isEmpty()) {
            throw new AssertionError("Confirmed terminal state rolled back: " + terminal);
        }
        Long dispatch = null;
        if (run != null) {
            dispatch = fixture.jdbc.queryForObject("SELECT MIN(a.dispatched_at_ms) FROM ast_task_attempts a "
                    + "JOIN ast_tasks t ON t.id=a.task_id JOIN ast_jobs j ON j.id=t.job_id "
                    + "WHERE j.run_id=? AND a.attempt_no>1", Long.class, run);
            if (retryExpected && dispatch == null) {
                throw new AssertionError("Expected actual recovered Attempt dispatch absent");
            }
        }
        Long claimedAt = claim == null ? null : number(claim, "statement_at_ms");
        Long activatedAt = active == null ? null : number(active, "statement_at_ms");
        Long expiry = claim == null ? null : number(claim, "old_expire_at_ms");
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("runId", RUN_ID);
        result.put("scenario", scenario);
        result.put("sharedFaultLabels", scenarios);
        result.put("faultConditions", facts);
        result.put("testName", testName);
        result.put("schema", fixture.schema);
        result.put("businessRunId", run);
        result.put("bucketId", original.getId());
        result.put("topology", fixture.children.stream().map(child -> Map.of("id", child.id, "pid", child.process.pid(),
                "role", child.http == 0 ? "WORKER" : "BROKER")).toList());
        result.put("configuration", Map.of("executionLeaseMillis", fixture.executionLease.toMillis(),
                "bucketLeaseMillis", 9000, "bucketRenewBatchSize", fixture.bucketRenewBatchSize,
                "failoverEnabled", fixture.failover));
        result.put("clockSemantics", "Database trigger/activation timestamps are statement times, visible only after COMMIT, not exact COMMIT times. "
                + "Fault/visibility are observer monotonic bounds with UTC labels; JVM UTC is never subtracted from database time. "
                + "A poll observation includes query/scheduling delay and is not an exact takeover instant.");
        result.put("broker_failure_time", fault);
        result.put("bucket_lease_expire_time", timestamp(expiry, claim == null ? noTakeoverReason : null));
        result.put("new_owner_acquired_time", timestamp(claimedAt, noTakeoverReason));
        result.put("scheduler_resumed_time", timestamp(activatedAt, plannedHandoff
                ? "Normal handoff atomically grants ACTIVE; no RECOVERING-to-ACTIVE transition exists" : noTakeoverReason));
        result.put("plannedHandoffActiveStatementMillis", plannedHandoff ? claimedAt : null);
        result.put("first_recovered_execution_time", timestamp(dispatch, dispatch == null ? recoveryReason : null));
        Map<String, Object> grantVisibility = duration(fault.isEmpty() ? null : 0L,
                claimObservedNanos == null ? null : (claimObservedNanos - number(fault, "beginNanos")) / 1_000_000,
                claimObservedNanos == null ? noTakeoverReason : null);
        result.put("grant_visible_after_fault_latency", grantVisibility);
        result.put("failover_latency", plannedHandoff ? duration(null, null,
                "Coordinator death does not cause Bucket failover: the independent source finishes normal handoff") : grantVisibility);
        result.put("failoverLatencyObservation", claimObservedNanos == null ? null : Map.of(
                "faultBeginNanos", fault.get("beginNanos"), "faultEndNanos", fault.get("endNanos"),
                "claimFirstObservedNanos", claimObservedNanos,
                "lowerMillis", (claimObservedNanos - number(fault, "endNanos")) / 1_000_000,
                "upperMillis", (claimObservedNanos - number(fault, "beginNanos")) / 1_000_000));
        result.put("bucket_takeover_latency", expiryTakeover ? duration(expiry, claimedAt, null)
                : duration(null, null, claim == null ? noTakeoverReason : (plannedHandoff
                ? "Planned handoff atomically revokes the old grant; not an expiry takeover"
                : "Explicit startup reacquires the same brokerId with a new instance; not a foreign-owner expiry takeover")));
        result.put("recovery_resume_latency", duration(claimedAt, dispatch, dispatch == null ? recoveryReason : null));
        if (transfer != null) {
            Map<String, Object> row = fixture.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE id=?", transfer);
            result.put("transfer", row);
            result.put("rebalance_duration", duration(number(row, "created_at_ms"), nullableNumber(row, "finished_at_ms"), null));
            result.put("rebalanceClockSemantics", "Persisted matching transfer created_at_ms to finished_at_ms using existing repository database-time fields");
        } else {
            result.put("rebalance_duration", duration(null, null, "No Bucket transfer was requested in this fault scenario"));
        }
        result.put("stale_broker_write_rejected_count", rejections.values().stream()
                .filter(reply -> "BROKER_FENCED".equals(reply.path("rejectionCode").asText())).count());
        result.put("stale_attempt_rejected_count", rejections.values().stream()
                .filter(reply -> "STALE_ATTEMPT".equals(reply.path("rejectionCode").asText())).count());
        List<Map<String, Object>> runEvents = (List<Map<String, Object>>) raw.get("test_ha_run_events");
        List<Map<String, Object>> adoptions = runEvents.stream().filter(row -> java.util.Objects.equals(run, row.get("run_id"))
                && (!java.util.Objects.equals(row.get("old_owner"), row.get("new_owner"))
                || !java.util.Objects.equals(row.get("old_epoch"), row.get("new_epoch")))).toList();
        if (run != null && takeoverExpected && !plannedHandoff && adoptions.isEmpty()) {
            throw new AssertionError("Required Run adoption evidence absent for " + scenario);
        }
        result.put("runAdoptionEvents", adoptions);
        result.put("recoveryVisibilityObservedNanos", recoveryObservedNanos);
        result.put("claimEvent", claim);
        result.put("activeEvent", active);
        result.put("occurrenceUniquenessQualification", "Logical-row duplicate query; a manual-only fixture is not independent proof of scheduled concurrency");
        return result;
    }

    private static Map<String, Object> timestamp(Long value, String reason) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (value == null && (reason == null || reason.isBlank())) {
            throw new AssertionError("Missing required timestamp without a nonapplicability reason");
        }
        result.put("databaseStatementMillis", value);
        result.put("reason", value == null ? reason : null);
        return result;
    }

    static Map<String, Object> duration(Long start, Long end, String reason) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (start == null || end == null) {
            if (reason == null || reason.isBlank()) {
                throw new AssertionError("Missing required metric evidence");
            }
            result.put("valueMillis", null);
            result.put("reason", reason);
        } else {
            if (end < start) {
                throw new AssertionError("Negative duration: " + start + " -> " + end);
            }
            result.put("valueMillis", Math.subtractExact(end, start));
            result.put("reason", null);
        }
        return result;
    }

    static void validateInventory(List<Map<String, Object>> records, String runId, Set<String> expected) {
        Set<String> actual = new HashSet<>();
        for (Map<String, Object> row : records) {
            if (!runId.equals(row.get("runId")) || !"PASS".equals(row.get("outcome"))) {
                throw new AssertionError("Stale or failed scenario record: " + row);
            }
            if (!actual.add((String) row.get("scenario"))) {
                throw new AssertionError("Duplicate scenario record: " + row.get("scenario"));
            }
        }
        if (!actual.equals(expected)) {
            throw new AssertionError("Expected " + expected + " but observed " + actual);
        }
    }

    static void installAudits(JdbcTemplate jdbc) {
        jdbc.execute("CREATE TABLE test_ha_bucket_events(id BIGINT AUTO_INCREMENT PRIMARY KEY,bucket_id INT,"
                + "old_owner VARCHAR(128),new_owner VARCHAR(128),old_instance VARCHAR(64),new_instance VARCHAR(64),"
                + "old_epoch BIGINT,new_epoch BIGINT,old_state VARCHAR(32),new_state VARCHAR(32),old_expire_at_ms BIGINT,"
                + "new_expire_at_ms BIGINT,statement_at_ms BIGINT) ENGINE=InnoDB");
        jdbc.execute("CREATE TRIGGER test_ha_bucket_event AFTER UPDATE ON ast_buckets FOR EACH ROW "
                + "INSERT INTO test_ha_bucket_events(bucket_id,old_owner,new_owner,old_instance,new_instance,old_epoch,new_epoch,"
                + "old_state,new_state,old_expire_at_ms,new_expire_at_ms,statement_at_ms) SELECT NEW.id,OLD.owner_broker_id,"
                + "NEW.owner_broker_id,OLD.owner_instance_id,NEW.owner_instance_id,OLD.epoch,NEW.epoch,OLD.state,NEW.state,"
                + "OLD.lease_expire_at_ms,NEW.lease_expire_at_ms," + NOW + " WHERE NOT(OLD.owner_broker_id<=>NEW.owner_broker_id) "
                + "OR NOT(OLD.owner_instance_id<=>NEW.owner_instance_id) OR OLD.epoch<>NEW.epoch OR OLD.state<>NEW.state");
        jdbc.execute("CREATE TABLE test_ha_run_events(id BIGINT AUTO_INCREMENT PRIMARY KEY,run_id VARCHAR(64),"
                + "old_owner VARCHAR(128),new_owner VARCHAR(128),old_epoch BIGINT,new_epoch BIGINT,old_state VARCHAR(32),"
                + "new_state VARCHAR(32),statement_at_ms BIGINT) ENGINE=InnoDB");
        jdbc.execute("CREATE TRIGGER test_ha_run_event AFTER UPDATE ON ast_runs FOR EACH ROW INSERT INTO test_ha_run_events"
                + "(run_id,old_owner,new_owner,old_epoch,new_epoch,old_state,new_state,statement_at_ms) "
                + "SELECT NEW.id,OLD.broker_id,NEW.broker_id,OLD.owner_epoch,NEW.owner_epoch,OLD.status,NEW.status," + NOW
                + " WHERE NOT(OLD.broker_id<=>NEW.broker_id) OR NOT(OLD.owner_epoch<=>NEW.owner_epoch) OR OLD.status<>NEW.status");
        jdbc.execute("CREATE TABLE test_ha_attempt_events(id BIGINT AUTO_INCREMENT PRIMARY KEY,attempt_id VARCHAR(64),"
                + "task_id VARCHAR(64),attempt_no INT,old_state VARCHAR(32),new_state VARCHAR(32),fencing_token BIGINT,"
                + "dispatched_at_ms BIGINT,lease_expire_at_ms BIGINT,statement_at_ms BIGINT) ENGINE=InnoDB");
        for (String event : List.of("INSERT", "UPDATE")) {
            jdbc.execute("CREATE TRIGGER test_ha_attempt_" + event.toLowerCase() + " AFTER " + event
                    + " ON ast_task_attempts FOR EACH ROW INSERT INTO test_ha_attempt_events(attempt_id,task_id,attempt_no,"
                    + "old_state,new_state,fencing_token,dispatched_at_ms,lease_expire_at_ms,statement_at_ms) SELECT NEW.id,"
                    + "NEW.task_id,NEW.attempt_no," + (event.equals("INSERT") ? "NULL" : "OLD.status")
                    + ",NEW.status,NEW.fencing_token,NEW.dispatched_at_ms,NEW.lease_expire_at_ms," + NOW
                    + (event.equals("INSERT") ? "" : " WHERE OLD.status<>NEW.status"));
        }
        jdbc.execute("CREATE TABLE test_ha_terminal_events(id BIGINT AUTO_INCREMENT PRIMARY KEY,entity_kind VARCHAR(16),"
                + "entity_id VARCHAR(64),old_state VARCHAR(32),new_state VARCHAR(32),statement_at_ms BIGINT) ENGINE=InnoDB");
        for (String entity : List.of("runs", "jobs", "tasks", "task_attempts")) {
            jdbc.execute("CREATE TRIGGER test_ha_terminal_" + entity + " AFTER UPDATE ON ast_" + entity
                    + " FOR EACH ROW INSERT INTO test_ha_terminal_events(entity_kind,entity_id,old_state,new_state,statement_at_ms)"
                    + " SELECT '" + entity + "',NEW.id,OLD.status,NEW.status," + NOW
                    + " WHERE OLD.status IN ('SUCCESS','FAILED','DEAD','CANCELLED','LOST','TIMEOUT') AND OLD.status<>NEW.status");
        }
    }

    private static long number(Map<String, Object> row, String column) {
        Long value = nullableNumber(row, column);
        if (value == null) {
            throw new AssertionError("Required persisted field absent: " + column + " in " + row);
        }
        return value;
    }

    private static Long nullableNumber(Map<String, Object> row, String column) {
        Object value = row.get(column);
        return value == null ? null : ((Number) value).longValue();
    }

    private void write(String filename, Object value) throws Exception {
        Files.writeString(directory.resolve(filename), evidenceJson(value), StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING);
    }

    static String evidenceJson(Object value) throws Exception {
        return EVIDENCE_JSON.writeValueAsString(value);
    }

    @Override
    public void close() throws Exception {
        if (closed) {
            return;
        }
        closed = true;
        fixture.haMetrics = null;
        if (!passed) {
            Map<String, Object> failure = new LinkedHashMap<>();
            failure.put("runId", RUN_ID);
            failure.put("schema", fixture.schema);
            failure.put("testName", testName);
            failure.put("outcome", "FAIL");
            failure.put("reason", "Scenario exited before successful assertions and metric validation; consult matching JUnit/log");
            try {
                write("raw.json", raw());
            } catch (Exception exportFailure) {
                failure.put("rawExportFailure", exportFailure.toString());
                failure.put("fault", fault);
                failure.put("observations", observations);
            }
            for (String scenario : scenarios) {
                failure.put("scenario", scenario);
                write(scenario + ".json", failure);
            }
        }
        write("lifecycle.json", Map.of("runId", RUN_ID, "schema", fixture.schema, "scenarios", scenarios,
                "outcome", passed ? "PASS" : "FAIL"));
    }
}
