package dev.asteria.storage;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.common.metrics.Telemetry;
import dev.asteria.storage.retry.RetryPolicy;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;

/** Ordinary-task persistence. Network calls never run inside these transactions. */
public final class JdbcTaskStore {
    private static final String DATABASE_NOW_MS = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)";
    private static final RetryPolicy NO_RETRY = RetryPolicy.fixed(0, 0);
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    // Briefly queue competing ACK / STARTED / terminal writes before taking a pool connection.
    // Advisory only. On contention the database still serializes the full fenced transaction.
    private final java.util.concurrent.locks.ReentrantLock[] eventLanes = java.util.stream.IntStream.range(0, 64)
            .mapToObj(i -> new java.util.concurrent.locks.ReentrantLock(true))
            .toArray(java.util.concurrent.locks.ReentrantLock[]::new);
    private final String brokerId;
    private final JdbcBucketStore buckets;
    private final TaskAttemptRepository attempts;
    private final TaskStateMachine stateMachine;
    private final java.util.function.DoubleSupplier jitter;
    private final Duration leaseDuration;
    private final boolean admissionEnabled;
    private TaskObservations observations = new TaskObservations(Telemetry.OFF);
    private BucketWriteGuard guard;
    private BucketAuthorization authorization;
    private BrokerSession session;
    private volatile java.util.function.BooleanSupplier permitted = () -> true;

    public JdbcTaskStore(DataSource source, String brokerId) {
        this(source, brokerId, () -> java.util.concurrent.ThreadLocalRandom.current().nextDouble());
    }

    /** Supplies a jitter source for reproducible retry decisions; sampled only for admitted retries. */
    public JdbcTaskStore(DataSource source, String brokerId, java.util.function.DoubleSupplier jitter) {
        this(source, brokerId, jitter, Duration.ofSeconds(30));
    }

    public JdbcTaskStore(DataSource source, String brokerId, Duration leaseDuration) {
        this(source, brokerId, () -> java.util.concurrent.ThreadLocalRandom.current().nextDouble(), leaseDuration);
    }

    /** Configures database-time allocation and renewal duration. */
    public JdbcTaskStore(DataSource source, String brokerId, java.util.function.DoubleSupplier jitter,
                         Duration leaseDuration) {
        this(source, brokerId, jitter, leaseDuration, true, TaskStateMachine.DEFAULT_MAX_DELAY_COUNT);
    }

    private JdbcTaskStore(DataSource source, String brokerId, java.util.function.DoubleSupplier jitter,
                          Duration leaseDuration, boolean admissionEnabled, int maxDelayCount) {
        if (brokerId == null || brokerId.isBlank()) {
            throw new IllegalArgumentException("Stable Broker ID required");
        }
        this.brokerId = brokerId;
        this.jitter = Objects.requireNonNull(jitter, "Jitter source required");
        try {
            if (leaseDuration == null || leaseDuration.toMillis() < 1) {
                throw new IllegalArgumentException("Positive millisecond lease duration required");
            }
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Lease duration exceeds millisecond range", overflow);
        }
        this.leaseDuration = leaseDuration;
        this.admissionEnabled = admissionEnabled;
        this.stateMachine = new TaskStateMachine(maxDelayCount);
        buckets = new JdbcBucketStore(source);
        attempts = new TaskAttemptRepository(source);
        jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(5);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
        transaction.setTimeout(10);
    }

    /** Creates a production store bound to an explicit Broker session and grant source. */
    public JdbcTaskStore(DataSource source, BrokerSession session, BucketAuthorization authorization,
                         Duration leaseDuration) {
        this(source, session, authorization, () -> java.util.concurrent.ThreadLocalRandom.current().nextDouble(),
                leaseDuration);
    }

    public JdbcTaskStore(DataSource source, BrokerSession session, BucketAuthorization authorization,
                         Duration leaseDuration, boolean admissionEnabled) {
        this(source, session, authorization, leaseDuration, admissionEnabled, TaskStateMachine.DEFAULT_MAX_DELAY_COUNT);
    }

    /** Applies a per-Task capacity delay budget alongside the existing per-Bucket occupancy limit. */
    public JdbcTaskStore(DataSource source, BrokerSession session, BucketAuthorization authorization,
                         Duration leaseDuration, boolean admissionEnabled, int maxDelayCount) {
        this(source, session, authorization, () -> java.util.concurrent.ThreadLocalRandom.current().nextDouble(),
                leaseDuration, admissionEnabled, maxDelayCount);
    }

    public JdbcTaskStore(DataSource source, BrokerSession session, BucketAuthorization authorization,
                         java.util.function.DoubleSupplier jitter, Duration leaseDuration) {
        this(source, session, authorization, jitter, leaseDuration, true, TaskStateMachine.DEFAULT_MAX_DELAY_COUNT);
    }

    private JdbcTaskStore(DataSource source, BrokerSession session, BucketAuthorization authorization,
                          java.util.function.DoubleSupplier jitter, Duration leaseDuration, boolean admissionEnabled,
                          int maxDelayCount) {
        this(source, Objects.requireNonNull(session, "Broker session required").getBrokerId(), jitter, leaseDuration,
                admissionEnabled, maxDelayCount);
        this.session = session;
        this.authorization = Objects.requireNonNull(authorization, "Bucket authorization required");
        this.guard = new BucketWriteGuard(source, session, authorization);
    }

    public JdbcTaskStore(DataSource source, BrokerSession session, BucketAuthorization authorization,
                         Duration leaseDuration, boolean admissionEnabled, int maxDelayCount, Telemetry telemetry) {
        this(source, session, authorization, leaseDuration, admissionEnabled, maxDelayCount);
        observations = new TaskObservations(telemetry);
        guard = new BucketWriteGuard(source, session, authorization, telemetry);
    }

    public TaskObservations observations() {
        return observations;
    }

    private BucketWriteGuard writeGuard() {
        if (guard == null || !permitted.getAsBoolean()) {
            throw new BrokerFencedException("Store has no Broker session or Bucket authorization");
        }
        return guard;
    }

    private <T> T sessionWrite(java.util.function.Supplier<T> operation) {
        return transaction.execute(status -> {
            BucketWriteGuard current = writeGuard();
            current.requireSession();
            T result = operation.get();
            current.finishSession();
            return result;
        });
    }

    public void permitWhile(java.util.function.BooleanSupplier permitted) {
        this.permitted = Objects.requireNonNull(permitted);
    }

    public String createWorkflow(String name, String description, Instant now) {
        if (name == null || name.isBlank() || name.length() > 255) {
            throw new IllegalArgumentException("Workflow name must contain 1..255 characters");
        }
        String id = UUID.randomUUID().toString();
        sessionWrite(() -> jdbc.update("INSERT INTO ast_workflows(id,name,description,created_at_ms,updated_at_ms) VALUES (?,?,?,?,?)",
                id, name, description, now.toEpochMilli(), now.toEpochMilli()));
        return id;
    }

    public WorkflowData getWorkflow(String id) {
        List<WorkflowData> rows = jdbc.query("""
                SELECT w.*, r.configuration FROM ast_workflows w LEFT JOIN ast_workflow_revisions r
                  ON r.workflow_id=w.id AND r.revision=w.published_revision WHERE w.id=?
                """, (rs, row) -> new WorkflowData(rs.getString("id"), rs.getString("name"),
                rs.getString("description"), rs.getString("draft"),
                rs.getObject("published_revision", Integer.class), rs.getString("configuration"),
                time(rs, "created_at_ms"), time(rs, "updated_at_ms")), id);
        if (rows.isEmpty()) {
            throw new NoSuchElementException("Workflow not found: " + id);
        }
        return rows.get(0);
    }

    public void updateWorkflow(String id, String name, String description, Instant now) {
        if (name == null || name.isBlank() || name.length() > 255) {
            throw new IllegalArgumentException("Workflow name must contain 1..255 characters");
        }
        sessionWrite(() -> {
            requireExisting(jdbc.update("UPDATE ast_workflows SET name=?,description=?,updated_at_ms=? WHERE id=?",
                    name, description, now.toEpochMilli(), id), "Workflow", id);
            return null;
        });
    }

    public void saveWorkflowDraft(String id, String configuration, Instant now) {
        Objects.requireNonNull(configuration, "Workflow draft required");
        sessionWrite(() -> {
            requireExisting(jdbc.update("UPDATE ast_workflows SET draft=?,updated_at_ms=? WHERE id=?",
                    configuration, now.toEpochMilli(), id), "Workflow", id);
            return null;
        });
    }

    public int publishWorkflow(String id, Consumer<String> validator, Instant now) {
        return sessionWrite(() -> {
            List<WorkflowData> rows = jdbc.query("SELECT * FROM ast_workflows WHERE id=? FOR UPDATE",
                    (rs, row) -> new WorkflowData(rs.getString("id"), rs.getString("name"),
                            rs.getString("description"), rs.getString("draft"),
                            rs.getObject("published_revision", Integer.class), null,
                            time(rs, "created_at_ms"), time(rs, "updated_at_ms")), id);
            if (rows.isEmpty()) {
                throw new NoSuchElementException("Workflow not found: " + id);
            }
            WorkflowData workflow = rows.get(0);
            if (workflow.getDraft() == null) {
                throw new IllegalStateException("Save a Workflow draft before publishing");
            }
            validator.accept(workflow.getDraft());
            int revision = workflow.getPublishedRevision() == null ? 1
                    : Math.addExact(workflow.getPublishedRevision(), 1);
            jdbc.update("INSERT INTO ast_workflow_revisions(workflow_id,revision,configuration,published_at_ms) "
                    + "VALUES (?,?,?,?)", id, revision, workflow.getDraft(), now.toEpochMilli());
            jdbc.update("UPDATE ast_workflows SET published_revision=?,draft=NULL,updated_at_ms=? WHERE id=?",
                    revision, now.toEpochMilli(), id);
            return revision;
        });
    }

    public String createTrigger(String name, Instant now) {
        if (name == null || name.isBlank() || name.length() > 255) {
            throw new IllegalArgumentException("Trigger name must contain 1..255 characters");
        }
        String id = UUID.randomUUID().toString();
        sessionWrite(() -> jdbc.update("INSERT INTO ast_triggers(id, name, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?)",
                id, name, now.toEpochMilli(), now.toEpochMilli()));
        return id;
    }

    public TriggerData getTrigger(String id) {
        return trigger(id, false);
    }

    public void saveDraft(String id, String configuration, Instant now) {
        Objects.requireNonNull(configuration, "Draft required");
        sessionWrite(() -> {
            int changed = jdbc.update("UPDATE ast_triggers SET draft=?, updated_at_ms=? WHERE id=?",
                    configuration, now.toEpochMilli(), id);
            requireExisting(changed, "Trigger", id);
            return null;
        });
    }

    /** Validate the locked draft and append a new immutable revision atomically. */
    public int publish(String id, Consumer<String> validator, Instant now) {
        return publishScheduled(id, draft -> {
            validator.accept(draft);
            return new ScheduleDefinition("MANUAL", null, "UTC", null, 0, null);
        }, now);
    }

    /** Publishes a revision and its immutable Schedule in one database transaction. */
    public int publishScheduled(String id, Function<String, ScheduleDefinition> scheduleFactory, Instant now) {
        BucketWriteScope scope = writeGuard().requireScope(buckets.bucketFor(id), true);
        return transaction.execute(status -> {
            writeGuard().lock(scope, true);
            TriggerData trigger = trigger(id, true);
            if (trigger.getDraft() == null) {
                throw new IllegalStateException("Save a draft before publishing");
            }
            ScheduleDefinition schedule = Objects.requireNonNull(scheduleFactory.apply(trigger.getDraft()),
                    "Published schedule required");
            JsonNode triggerConfiguration = Json.read(trigger.getDraft(), JsonNode.class);
            if ("WORKFLOW".equals(triggerConfiguration.path("targetType").asText("EXECUTOR"))) {
                String workflowId = triggerConfiguration.path("workflowId").asText();
                int workflowRevision = triggerConfiguration.path("workflowRevision").asInt();
                Integer published = jdbc.query("SELECT published_revision FROM ast_workflows WHERE id=?",
                        rs -> rs.next() ? rs.getObject(1, Integer.class) : null, workflowId);
                if (published == null || jdbc.queryForObject("SELECT COUNT(*) FROM ast_workflow_revisions "
                        + "WHERE workflow_id=? AND revision=?", Integer.class, workflowId, workflowRevision) != 1) {
                    throw new IllegalArgumentException("Trigger must reference an existing Workflow revision");
                }
            }
            int revision = trigger.getPublishedRevision() == null ? 1 : Math.addExact(trigger.getPublishedRevision(), 1);
            jdbc.update("INSERT INTO ast_trigger_revisions(trigger_id, revision, configuration, published_at_ms) VALUES (?, ?, ?, ?)",
                    id, revision, trigger.getDraft(), now.toEpochMilli());
            jdbc.update("UPDATE ast_triggers SET published_revision=?, draft=NULL, updated_at_ms=? WHERE id=?",
                    revision, now.toEpochMilli(), id);
            jdbc.update("UPDATE ast_schedules SET enabled=FALSE WHERE trigger_id=? AND enabled=TRUE", id);
            String scheduleId = UUID.randomUUID().toString();
            jdbc.update("""
                    INSERT INTO ast_schedules(id, trigger_id, revision, type, cron_expression, time_zone,
                        interval_ms, initial_delay_ms, enabled, next_fire_time_ms, bucket_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, scheduleId, id, revision, schedule.getType(), schedule.getCron(),
                    schedule.getTimeZone(), schedule.getIntervalMillis(), schedule.getInitialDelayMillis(),
                    trigger.isEnabled(), millis(schedule.getNextFireTime()), buckets.bucketFor(scheduleId));
            writeGuard().beforeCommit(scope, true);
            return revision;
        });
    }

    public void setEnabled(String id, boolean enabled, Instant now) {
        BucketWriteScope scope = writeGuard().requireScope(buckets.bucketFor(id), enabled);
        transaction.executeWithoutResult(status -> {
            writeGuard().lock(scope, enabled);
            TriggerData trigger = trigger(id, true);
            if (enabled && trigger.getPublishedRevision() == null) {
                throw new IllegalStateException("Publish before enabling");
            }
            jdbc.update("UPDATE ast_triggers SET enabled=?, updated_at_ms=? WHERE id=?", enabled, now.toEpochMilli(), id);
            jdbc.update("UPDATE ast_schedules SET enabled=? WHERE trigger_id=? AND revision=?",
                    enabled, id, trigger.getPublishedRevision());
            writeGuard().beforeCommit(scope, enabled);
        });
    }

    /** Create the three distinct ordinary-run records in one transaction, pinned to the current publication. */
    public RunData createRun(String triggerId, Instant now) {
        return createRun(triggerId, now, null);
    }

    /** Resolves an optional broadcast target snapshot from the locked published revision. */
    public RunData createRun(String triggerId, Instant now, Function<String, List<String>> targetResolver) {
        return createRun(triggerId, now, targetResolver, null);
    }

    /** A replay never authorizes a write or another dispatch. Read only committed mappings. */
    public RunData acceptedRun(String requestKey) {
        validateRequestKey(requestKey);
        List<String> ids = jdbc.queryForList("SELECT run_id FROM ast_manual_requests WHERE request_key=?",
                String.class, requestKey);
        return ids.isEmpty() ? null : getRun(ids.get(0));
    }

    private static void validateRequestKey(String key) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) {
            throw new IllegalArgumentException("Invalid Idempotency-Key");
        }
    }

    public RunData createRun(String triggerId, Instant now, Function<String, List<String>> targetResolver,
                             String requestKey) {
        if (requestKey != null) {
            validateRequestKey(requestKey);
        }
        trigger(triggerId, false);
        BucketWriteScope scope = writeGuard().requireScope(buckets.bucketFor(triggerId), true);
        return transaction.execute(status -> {
            writeGuard().lock(scope, true, true);
            TriggerData trigger = trigger(triggerId, true);
            if (!trigger.isEnabled() || trigger.getPublishedRevision() == null) {
                throw new IllegalStateException("Trigger must be published and enabled");
            }
            requireBacklogRoom(scope);
            String configuration = publishedConfiguration(triggerId, trigger.getPublishedRevision());
            List<String> targets = targetResolver == null ? null : targetResolver.apply(configuration);
            RunData run = createRunRecords(triggerId, trigger.getPublishedRevision(), null, now, targets, scope, configuration, false);
            if (requestKey != null) {
                // A concurrent loser rolls back the entire graph before reading the winner.
                jdbc.update("INSERT INTO ast_manual_requests(request_key,run_id) VALUES (?,?)",
                        requestKey, run.getId());
            }
            observations.accepted(run, null);
            writeGuard().beforeCommit(scope, true);
            return run;
        });
    }

    /** Returns enabled, current-revision schedules for bounded occurrence generation. */
    public List<ScheduleData> activeSchedules() {
        return activeSchedules(null);
    }

    /** Skip distant and feedback-blocked schedules before materializing grants and Cron configurations. */
    public List<ScheduleData> activeSchedules(Instant horizon) {
        String cutoff = horizon == null ? "" : " AND s.next_fire_time_ms<=?";
        Object[] args = horizon == null ? new Object[] {brokerId, session == null ? "" : session.getInstanceId()}
                : new Object[] {brokerId, session == null ? "" : session.getInstanceId(), horizon.toEpochMilli()};
        return jdbc.query("""
                SELECT s.*,b.owner_instance_id AS scope_instance,b.epoch AS scope_epoch FROM ast_schedules s JOIN ast_triggers t ON t.id=s.trigger_id
                JOIN ast_buckets b ON b.id=s.bucket_id
                WHERE s.enabled=TRUE AND t.enabled=TRUE AND s.revision=t.published_revision AND s.type<>'MANUAL'
                  AND b.owner_broker_id=? AND b.owner_instance_id=? AND b.state='ACTIVE'
                  AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)
                """ + cutoff + " ORDER BY s.id", (rs, index) -> mapSchedule(rs), args)
                .stream().filter(schedule -> schedule.getScope() != null).toList();
    }

    /** Saves a bounded window only if the schedule still has the expected next time. */
    public boolean saveOccurrenceWindow(String scheduleId, Instant expectedNextFireTime, List<Instant> fireTimes,
                                        Instant nextFireTime, Instant now) {
        throw new BrokerFencedException("Schedule snapshot scope required");
    }

    public boolean saveOccurrenceWindow(String scheduleId, Instant expectedNextFireTime, List<Instant> fireTimes,
                                        Instant nextFireTime, Instant now, BucketWriteScope scope) {
        return transaction.execute(status -> {
            writeGuard().lock(scope, true);
            List<String[]> contexts = jdbc.query("SELECT trigger_id,bucket_id FROM ast_schedules WHERE id=?",
                    (rs, row) -> new String[] {rs.getString(1), rs.getString(2)}, scheduleId);
            if (contexts.isEmpty() || Integer.parseInt(contexts.get(0)[1]) != scope.getBucketId()) {
                return false;
            }
            TriggerData trigger = trigger(contexts.get(0)[0], true);
            List<ScheduleData> rows = jdbc.query("SELECT s.*,b.owner_instance_id AS scope_instance,b.epoch AS scope_epoch FROM ast_schedules s JOIN ast_buckets b ON b.id=s.bucket_id WHERE s.id=? FOR UPDATE",
                    (rs, index) -> mapSchedule(rs), scheduleId);
            if (rows.isEmpty()) {
                return false;
            }
            ScheduleData schedule = rows.get(0);
            if (!trigger.isEnabled() || !Objects.equals(trigger.getPublishedRevision(), schedule.getRevision())
                    || !schedule.isEnabled() || !Objects.equals(schedule.getNextFireTime(), expectedNextFireTime)) {
                return false;
            }
            for (Instant fireTime : fireTimes) {
                insertOccurrence(scheduleId, fireTime, now);
            }
            if (!Objects.equals(expectedNextFireTime, nextFireTime)) {
                jdbc.update("UPDATE ast_schedules SET next_fire_time_ms=? WHERE id=?",
                        millis(nextFireTime), scheduleId);
            }
            writeGuard().beforeCommit(scope, true);
            return true;
        });
    }

    /** Atomically claims due Occurrences, creates their Run hierarchy, and marks them TRIGGERED. */
    public List<RunData> claimDueOccurrences(Instant now, int limit) {
        return claimDueOccurrences(now, limit, null);
    }

    /** Claims due occurrences and resolves broadcast targets before creating their Tasks in the same transaction. */
    public List<RunData> claimDueOccurrences(Instant now, int limit,
                                             Function<String, List<String>> targetResolver) {
        return claimDueOccurrences(now, limit, targetResolver, run -> { });
    }

    /** Offer each committed Run immediately. The normal READY scan repairs interrupted offers. */
    public List<RunData> claimDueOccurrences(Instant now, int limit,
                                             Function<String, List<String>> targetResolver,
                                             java.util.function.Consumer<RunData> onClaimed) {
        return claimWindow(now, now, limit, targetResolver, onClaimed, ignored -> { }, null);
    }

    /** A future row is a wake-up hint only. Re-read it when due, even on the same Broker. */
    public List<RunData> claimWindow(Instant now, Instant horizon, int limit,
                                     Function<String, List<String>> targetResolver,
                                     java.util.function.Consumer<RunData> onClaimed,
                                     java.util.function.Consumer<Instant> nextWake,
                                     java.util.concurrent.Executor executor) {
        Objects.requireNonNull(onClaimed);
        if (limit < 1) {
            throw new IllegalArgumentException("Positive claim limit required");
        }
        if (session == null) {
            return List.of();
        }
        List<OccurrenceCandidate> due = jdbc.query("""
                SELECT o.id,o.bucket_id,b.epoch,o.fire_time_ms,s.id,s.trigger_id FROM ast_occurrences o
                JOIN ast_schedules s ON s.id=o.schedule_id
                JOIN ast_triggers t ON t.id=s.trigger_id
                JOIN ast_buckets b ON b.id=o.bucket_id
                WHERE o.status='WAITING' AND o.fire_time_ms<=? AND s.enabled=TRUE AND t.enabled=TRUE
                    AND s.revision=t.published_revision AND b.owner_broker_id=? AND b.owner_instance_id=?
                    AND b.state='ACTIVE' AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)
                ORDER BY o.fire_time_ms,o.id LIMIT ?
                """, (rs, index) -> new OccurrenceCandidate(rs.getString(1),
                        new BucketWriteScope(rs.getInt(2), brokerId, session.getInstanceId(), rs.getLong(3)),
                        Instant.ofEpochMilli(rs.getLong(4)), rs.getString(5), rs.getString(6)),
                horizon.toEpochMilli(), brokerId, session.getInstanceId(), limit);
        int count = 0;
        while (count < due.size() && !due.get(count).fireTime.isAfter(now)) {
            count++;
        }
        if (count < due.size()) {
            nextWake.accept(due.get(count).fireTime);
        }
        if (count == 0 || !session.isValid()) {
            return List.of();
        }
        var ready = due.subList(0, count);
        if (executor == null || count < 2) {
            return claimBatch(ready, now, targetResolver, onClaimed);
        }
        // Preserve order within each Bucket. Do not share a transaction between grants.
        var groups = ready.stream().collect(java.util.stream.Collectors.groupingBy(
                candidate -> candidate.scope.getBucketId(), java.util.LinkedHashMap::new,
                java.util.stream.Collectors.toList()));
        var pending = groups.values().stream().map(batch -> java.util.concurrent.CompletableFuture.supplyAsync(
                () -> claimBatch(batch, now, targetResolver, onClaimed), executor)).toList();
        java.util.concurrent.CompletableFuture.allOf(pending.toArray(java.util.concurrent.CompletableFuture[]::new)).join();
        return pending.stream().flatMap(future -> future.join().stream()).toList();
    }

    private List<RunData> claimBatch(List<OccurrenceCandidate> due, Instant now,
                                     Function<String, List<String>> targetResolver,
                                     java.util.function.Consumer<RunData> onClaimed) {
        List<RunData> runs = new java.util.ArrayList<>();
        for (OccurrenceCandidate candidate : due) {
            RunData run;
            try {
                run = claimOccurrence(candidate.id, now, targetResolver, candidate.scope, candidate);
            } catch (BrokerFencedException | BrokerRetiringException fenced) {
                continue;
            }
            if (run != null) {
                runs.add(run);
                onClaimed.accept(run);
            }
        }
        return runs;
    }

    /** Revalidates ownership under a partition lock even if the candidate was loaded before a transfer. */
    public RunData claimOccurrence(String occurrenceId, Instant now, Function<String, List<String>> targetResolver) {
        throw new BrokerFencedException("Occurrence snapshot scope required");
    }

    public RunData claimOccurrence(String occurrenceId, Instant now, Function<String, List<String>> targetResolver,
                                   BucketWriteScope scope) {
        return claimOccurrence(occurrenceId, now, targetResolver, scope, null);
    }

    private RunData claimOccurrence(String occurrenceId, Instant now, Function<String, List<String>> targetResolver,
                                    BucketWriteScope scope, OccurrenceCandidate candidate) {
        return transaction.execute(status -> {
            writeGuard().lock(scope, true, true);
            String triggerId;
            String scheduleId;
            if (candidate == null) {
                List<String[]> links = jdbc.query("SELECT s.trigger_id,s.id FROM ast_occurrences o "
                                + "JOIN ast_schedules s ON s.id=o.schedule_id WHERE o.id=? AND o.bucket_id=?",
                        (rs, row) -> new String[] {rs.getString(1), rs.getString(2)}, occurrenceId, scope.getBucketId());
                if (links.isEmpty()) {
                    return null;
                }
                triggerId = links.get(0)[0];
                scheduleId = links.get(0)[1];
            } else {
                triggerId = candidate.triggerId;
                scheduleId = candidate.scheduleId;
            }
            TriggerData trigger = trigger(triggerId, true);
            List<ScheduleRunContext> revisions = jdbc.query("SELECT revision,type FROM ast_schedules WHERE id=? "
                            + "AND trigger_id=? AND enabled=TRUE FOR UPDATE",
                    (rs, row) -> new ScheduleRunContext(triggerId, rs.getInt(1), rs.getString(2)), scheduleId, triggerId);
            List<Long> occurrences = jdbc.query("SELECT fire_time_ms FROM ast_occurrences WHERE id=? AND schedule_id=? "
                            + "AND bucket_id=? AND status='WAITING' AND fire_time_ms<=? FOR UPDATE",
                    (rs, row) -> rs.getLong(1), occurrenceId, scheduleId, scope.getBucketId(), now.toEpochMilli());
            if (!trigger.isEnabled() || revisions.isEmpty() || occurrences.isEmpty()
                    || !Objects.equals(trigger.getPublishedRevision(), revisions.get(0).revision)) {
                return null;
            }
            ScheduleRunContext context = revisions.get(0);
            String configuration = publishedConfiguration(context.triggerId, context.revision);
            List<String> targets = targetResolver == null ? null : targetResolver.apply(configuration);
            int claimed = jdbc.update("UPDATE ast_occurrences SET status='CLAIMED',claim_epoch=? "
                            + "WHERE id=? AND status='WAITING' AND bucket_id=?",
                    scope.getEpoch(), occurrenceId, scope.getBucketId());
            if (claimed != 1) {
                throw new org.springframework.dao.OptimisticLockingFailureException("Occurrence changed before claim: " + occurrenceId);
            }
            RunData run = createRunRecords(context.triggerId, context.revision, occurrenceId, now, targets, scope,
                    configuration, "CRON".equals(context.type) || "FIXED_RATE".equals(context.type));
            observations.accepted(run, occurrences.get(0));
            int confirmed = jdbc.update("UPDATE ast_occurrences SET status='TRIGGERED' "
                            + "WHERE id=? AND status='CLAIMED' AND claim_epoch=?",
                    occurrenceId, scope.getEpoch());
            if (confirmed != 1) {
                throw new org.springframework.dao.OptimisticLockingFailureException("Occurrence changed before confirmation: " + occurrenceId);
            }
            writeGuard().beforeCommit(scope, true);
            return run;
        });
    }

    public RunData getRun(String id) {
        return transaction.execute(status -> readRun(id));
    }

    /** Narrow routing snapshot. All writes revalidate the grant and Attempt under lock. */
    public TaskRoute routeForTask(String taskId) {
        return jdbc.queryForObject("""
                SELECT r.id,r.bucket_id,r.workflow_id,t.target_worker_id,
                       b.owner_instance_id,b.epoch
                FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id
                LEFT JOIN ast_buckets b ON b.id=r.bucket_id AND b.owner_broker_id=? AND r.broker_id=b.owner_broker_id
                    AND r.owner_epoch=b.epoch AND b.state IN ('ACTIVE','DRAINING')
                    AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)
                WHERE t.id=?
                """, (rs, row) -> new TaskRoute(rs.getString(1), rs.getInt(2),
                snapshotScope(rs.getInt(2), rs.getString(5), rs.getLong(6)),
                rs.getString(3) != null || rs.getString(4) != null), brokerId, taskId);
    }

    public RunData runForTask(String taskId) {
        String runId = jdbc.queryForObject("SELECT j.run_id FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                + "WHERE t.id=?", String.class, taskId);
        return getRun(runId);
    }

    /** Applies one identity-bearing lifecycle fact atomically with Task/Attempt and Run aggregation. */
    public TaskTransitionResult applyTaskEvent(TaskEvent event) {
        return applyTaskEvent(event, null);
    }

    /** Optional Worker observation is never used for state transitions or grant checks. */
    public TaskTransitionResult applyTaskEvent(TaskEvent event, Instant workerFinished) {
        Objects.requireNonNull(event, "Task event required");
        var lane = event.getScope() == null ? null : eventLanes[event.getScope().getBucketId() % eventLanes.length];
        boolean reserved = false;
        try {
            if (lane != null && !org.springframework.transaction.support.TransactionSynchronizationManager
                    .isActualTransactionActive()) {
                try {
                    reserved = lane.tryLock(50, java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return transaction.execute(status -> {
            boolean manual = event.getType() == TaskEvent.Type.MANUAL_RETRY;
            BucketWriteScope scope = event.getScope();
            writeGuard().lock(scope, manual, manual);
            LockedTask locked = lockScopedTask(event.getTaskId(), scope, manual);
            TaskData previous = locked == null ? null : locked.task;
            if (previous == null) {
                return new TaskTransitionResult(TransitionDisposition.REJECTED, null, null,
                        "Task missing, Broker not permitted, or ownership changed");
            }
            TaskAttempt previousAttempt = previous.getCurrentAttemptNo() == 0 ? null : attempts.lockCurrent(previous);
            boolean continuesGrant = switch (event.getType()) {
                case STARTED, DISPATCH_ACK, DISPATCH_REJECTED, DISPATCH_NOT_SENT, WORKER_CAPACITY_REJECTED -> true;
                default -> false;
            };
            if (continuesGrant && previousAttempt != null
                    && !Objects.equals(previousAttempt.getAuthorizingBucketEpoch(), scope.getEpoch())) {
                return new TaskTransitionResult(TransitionDisposition.REJECTED, previous, previousAttempt,
                        "Attempt belongs to a previous Bucket grant", "BROKER_FENCED");
            }
            if (manual && !manualRunQuiescent(previous)) {
                return new TaskTransitionResult(TransitionDisposition.REJECTED, previous, previousAttempt,
                        "Manual retry requires a failed, fully settled Run without UNKNOWN");
            }
            boolean dispatchDelayEvent = switch (event.getType()) {
                case CAPACITY_DELAY, DELAY_DUE, CANCEL_DELAYED -> true;
                default -> false;
            };
            boolean workerCapacityRejected = event.getType() == TaskEvent.Type.WORKER_CAPACITY_REJECTED;
            boolean deferredDeadlineCheck = previous.getDelayReason() != null
                    && (event.getType() == TaskEvent.Type.EXPIRE_UNASSIGNED
                        || event.getType() == TaskEvent.Type.ROUTING_FAILED);
            boolean manualExecution = !dispatchDelayEvent && locked.manualExecution;
            RetryPolicy policy = switch (event.getType()) {
                case CAPACITY_DELAY, DELAY_DUE, CANCEL_DELAYED, WORKER_CAPACITY_REJECTED,
                     PREPARE_DISPATCH, PREPARE_RETRY, DISPATCH_ACK, STARTED, SUCCESS -> NO_RETRY;
                default -> retryPolicy(previous.getId());
            };
            Instant deadline = manual ? manualDeadline(previous.getId(), event.getNow()) : null;
            boolean allocating = event.getType() == TaskEvent.Type.PREPARE_DISPATCH
                    || event.getType() == TaskEvent.Type.PREPARE_RETRY;
            boolean recovering = event.getType() == TaskEvent.Type.LEASE_EXPIRED;
            boolean checkingGrant = previousAttempt != null && previousAttempt.getLeaseExpireAt() != null
                    && !previousAttempt.getStatus().isTerminal() && switch (event.getType()) {
                        case STARTED, SUCCESS, FAILED, STOPPED, DISPATCH_ACK -> true;
                        default -> false;
                    };
            boolean useDatabaseEventTime = recovering || dispatchDelayEvent || workerCapacityRejected || deferredDeadlineCheck;
            Instant grantedAt = allocating || checkingGrant || useDatabaseEventTime
                    ? databaseTime() : event.getNow();
            TaskEvent effective = useDatabaseEventTime ? event.atDatabaseTime(grantedAt) : event;
            boolean delaySlotAvailable = (event.getType() != TaskEvent.Type.CAPACITY_DELAY && !workerCapacityRejected)
                    || backlogHasRoom(scope.getBucketId());
            TaskTransitionResult result = stateMachine.transition(previous, previousAttempt, effective,
                    policy, jitter, manualExecution, deadline, grantedAt, leaseDuration, delaySlotAvailable);
            if (!result.isApplied()) {
                return result;
            }
            if (manual && previous.getRejectionReason() == RejectionReason.DELAYED_BACKLOG_FULL) {
                requireBacklogRoom(scope);
            }
            TaskData next = result.getTask();
            TaskAttempt nextAttempt = result.getAttempt();
            if (nextAttempt != previousAttempt) {
                if (next.getCurrentAttemptNo() != previous.getCurrentAttemptNo()) {
                    attempts.insert(nextAttempt, scope.getEpoch());
                    if (manualExecution) {
                        bindManualAttempt(next.getId(), next.getCurrentAttemptNo());
                    }
                } else if (recovering) {
                    attempts.expire(previousAttempt, nextAttempt, grantedAt);
                } else {
                    attempts.save(previousAttempt, nextAttempt);
                }
            }
            if (manual) {
                recordManualRetry(previous, next, event);
                jdbc.update("UPDATE ast_runs r JOIN ast_jobs j ON j.run_id=r.id SET r.owner_epoch=? WHERE j.id=?",
                        scope.getEpoch(), previous.getJobId());
                restoreWorkflowDependents(previous);
            }
            persistTask(previous, next);
            updateDelayedCount(scope, previous, next);
            boolean terminalTask = taskTerminal(next.getStatus()) && !taskTerminal(previous.getStatus());
            observations.changed(locked.runId, effective, previousAttempt, result, locked.manualExecution,
                    terminalTask, workerFinished);
            if (!dispatchDelayEvent || taskTerminal(next.getStatus())) {
                String runStatus = aggregate(locked, next, effective.getNow());
                observations.aggregate("run_aggregated", locked.runId, next, runStatus, terminal(runStatus));
                if (locked.workflow && !terminal(locked.runStatus) && terminal(runStatus)) {
                    scheduleFeedback(next.getJobId(), effective.getNow());
                }
            }
            TaskAttempt persisted = next.getCurrentAttemptNo() == 0 ? null : nextAttempt;
            if (persisted != null && recovering) {
                // Recovery writes only a subset of columns and uses the database revocation time.
                persisted = attempts.find(next.getId(), next.getCurrentAttemptNo()).orElseThrow();
            } else if (persisted != null && nextAttempt != previousAttempt) {
                Long epoch = persisted.getAuthorizingBucketEpoch();
                if (next.getCurrentAttemptNo() != previous.getCurrentAttemptNo()) {
                    epoch = scope.getEpoch();
                }
                persisted = persisted.storedSnapshot(epoch);
            }
            writeGuard().beforeCommit(scope, manual);
            return new TaskTransitionResult(result.getDisposition(), next, persisted,
                    result.getMessage(), result.getRejectionCode());
            });
        } catch (BrokerFencedException fenced) {
            return new TaskTransitionResult(TransitionDisposition.REJECTED, null, null,
                    fenced.getMessage(), "BROKER_FENCED");
        } finally {
            if (reserved) {
                lane.unlock();
            }
        }
    }

    /** Reads only expired current grants belonging to this Broker, using the recovery index and database time. */
    public List<RecoveryCandidate> expiredAttempts(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("Positive recovery batch size required");
        }
        if (!permitted.getAsBoolean() || session == null || !session.isValid()) {
            return List.of();
        }
        return jdbc.query("""
                    SELECT a.*,t.job_id,t.execution_id,t.version,r.bucket_id,b.epoch,
                           CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AS observed
                    FROM ast_task_attempts a
                    JOIN ast_tasks t ON t.id=a.task_id AND t.current_attempt_no=a.attempt_no
                    JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id
                    JOIN ast_buckets b ON b.id=r.bucket_id
                    WHERE a.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','UNKNOWN')
                        AND a.lease_expire_at_ms<=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AND a.fencing_token IS NOT NULL
                        AND t.status=a.status AND t.last_fencing_token=a.fencing_token
                        AND r.broker_id=? AND b.owner_broker_id=? AND b.owner_instance_id=?
                        AND r.owner_epoch=b.epoch AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AND b.state IN ('ACTIVE','DRAINING')
                    ORDER BY a.lease_expire_at_ms,a.task_id LIMIT ?
                    """, (rs, row) -> {
                        Instant now = Instant.ofEpochMilli(rs.getLong("observed"));
                        TaskAttempt attempt = TaskAttemptRepository.map(rs);
                        BucketWriteScope scope = new BucketWriteScope(rs.getInt("bucket_id"), brokerId,
                                session.getInstanceId(), rs.getLong("epoch"));
                        return new RecoveryCandidate(rs.getInt("bucket_id"),
                                TaskEvent.leaseExpired(rs.getString("job_id"), rs.getString("execution_id"),
                                        rs.getLong("version"), attempt, now).withScope(scope));
                    }, brokerId, brokerId, session.getInstanceId(), limit)
                .stream().filter(candidate -> authorization.isCurrent(candidate.getEvent().getScope())).toList();
    }

    /** Extends only a current RUNNING grant; no aggregation, feedback or dispatch occurs here. */
    public LeaseRenewalResult renewLease(LeaseRenewal request) {
        return LeaseRenewalResult.rejected("Bucket scope required", "BROKER_FENCED");
    }

    public LeaseRenewalResult renewLease(LeaseRenewal request, BucketWriteScope scope) {
        Objects.requireNonNull(request, "Renewal required");
        try {
        return transaction.execute(status -> {
            writeGuard().lock(scope, false);
            LockedTask locked = lockScopedTask(request.getTaskId(), scope, false);
            TaskData task = locked == null ? null : locked.task;
            if (task == null || !task.getJobId().equals(request.getJobId())) {
                return LeaseRenewalResult.rejected("Task association or ownership is not renewable");
            }
            if (!task.getExecutionId().equals(request.getExecutionId())
                    || task.getCurrentAttemptNo() != request.getAttemptNo()
                    || task.getLastFencingToken() != request.getFencingToken()) {
                return LeaseRenewalResult.rejected("Attempt authorization has been superseded", "STALE_ATTEMPT");
            }
            TaskAttempt attempt = attempts.lockCurrent(task);
            Instant now = databaseTime();
            if (attempt == null || !Objects.equals(attempt.getFencingToken(), request.getFencingToken())) {
                return LeaseRenewalResult.rejected("Attempt token is not current", "STALE_ATTEMPT");
            }
            if (!Objects.equals(attempt.getAuthorizingBucketEpoch(), scope.getEpoch())) {
                return LeaseRenewalResult.rejected("Execution lease cannot move to another Bucket grant", "BROKER_FENCED");
            }
            if (!attempt.getWorkerId().equals(request.getWorkerId())
                    || !Objects.equals(task.getWorkerId(), request.getWorkerId())) {
                return LeaseRenewalResult.rejected("Attempt Worker mismatch");
            }
            if (!attempt.getStatus().isTerminal() && attempt.getLeaseExpireAt() != null
                    && !now.isBefore(attempt.getLeaseExpireAt())) {
                return LeaseRenewalResult.rejected("Execution lease expired", "LEASE_EXPIRED");
            }
            if (!"RUNNING".equals(task.getStatus()) || task.getCancelRequestedAt() != null
                    || attempt.getStatus() != AttemptStatus.RUNNING
                    || !Objects.equals(task.getWorkerId(), request.getWorkerId())
                    || attempt.getCancelRequestedAt() != null || attempt.getLeaseExpireAt() == null
                    || !now.isBefore(attempt.getLeaseExpireAt())) {
                return LeaseRenewalResult.rejected("Attempt state is not renewable");
            }
            if (request.getRenewSeq() == attempt.getLeaseRenewSeq()) {
                return new LeaseRenewalResult(TransitionDisposition.DUPLICATE, attempt.getLeaseExpireAt(),
                        Math.subtractExact(attempt.getLeaseExpireAt().toEpochMilli(), now.toEpochMilli()), null);
            }
            Instant expiry;
            long version;
            try {
                if (request.getRenewSeq() != Math.addExact(attempt.getLeaseRenewSeq(), 1)) {
                    return LeaseRenewalResult.rejected("Renewal sequence is not the next sequence");
                }
                expiry = Instant.ofEpochMilli(Math.max(attempt.getLeaseExpireAt().toEpochMilli(),
                        Math.addExact(now.toEpochMilli(), leaseDuration.toMillis())));
                version = Math.addExact(task.getVersion(), 1);
            } catch (ArithmeticException overflow) {
                return LeaseRenewalResult.rejected("Renewal sequence or timestamp range exhausted");
            }
            attempts.renew(attempt, expiry, request.getRenewSeq(), now);
            int changed = jdbc.update("""
                    UPDATE ast_tasks SET version=?,updated_at_ms=?
                    WHERE id=? AND job_id=? AND execution_id=? AND current_attempt_no=?
                        AND status='RUNNING' AND version=? AND last_fencing_token=?
                        AND worker_id=? AND cancel_requested_at_ms IS NULL
                    """, version, now.toEpochMilli(), task.getId(), task.getJobId(), task.getExecutionId(),
                    task.getCurrentAttemptNo(), task.getVersion(), task.getLastFencingToken(), task.getWorkerId());
            if (changed != 1) {
                throw new org.springframework.dao.OptimisticLockingFailureException("Task changed during renewal");
            }
            writeGuard().beforeCommit(scope, false);
            return new LeaseRenewalResult(TransitionDisposition.APPLIED, expiry,
                    Math.subtractExact(expiry.toEpochMilli(), now.toEpochMilli()), null);
        });
        } catch (BrokerFencedException fenced) {
            return LeaseRenewalResult.rejected(fenced.getMessage(), "BROKER_FENCED");
        }
    }

    private Instant databaseTime() {
        Long millis = jdbc.queryForObject("SELECT " + DATABASE_NOW_MS, Long.class);
        return Instant.ofEpochMilli(Objects.requireNonNull(millis, "Database time required"));
    }

    /** Captures the database cutoff used for one rotation of the delayed task scanner. */
    public Instant databaseObservationTime() {
        return databaseTime();
    }

    /** A negative check is advisory for one tick. Positive pages still check scope and DB time. */
    public java.util.Optional<Instant> delayedScanCutoff() {
        return jdbc.query("SELECT " + DATABASE_NOW_MS + " FROM ast_tasks WHERE status='DELAYED' "
                        + "AND next_dispatch_at_ms<=" + DATABASE_NOW_MS + " LIMIT 1",
                (rs, index) -> Instant.ofEpochMilli(rs.getLong(1))).stream().findFirst();
    }

    /** Returns retry candidates without mutating their captured versions. */
    public List<TaskData> dueRetryTasks(Instant now, int limit) {
        return dueRetryTaskCandidates(now, limit).stream().map(ScopedTaskCandidate::getTask).toList();
    }

    private void persistTask(TaskData previous, TaskData next) {
        int changed = jdbc.update("""
                UPDATE ast_tasks SET worker_id=?,status=?,current_attempt_no=?,result=?,error_message=?,
                    error_stack_trace=?,started_at_ms=?,finished_at_ms=?,retry_count=?,next_retry_at_ms=?,
                    cancel_requested_at_ms=?,updated_at_ms=?,version=?,timeout_at_ms=?,dead_at_ms=?,last_fencing_token=?,
                    next_dispatch_at_ms=?,delay_reason=?,delay_count=?,rejection_reason=?
                WHERE id=? AND execution_id=? AND current_attempt_no=? AND status=? AND version=? AND last_fencing_token=?
                """, next.getWorkerId(), next.getStatus(), next.getCurrentAttemptNo(), next.getResult(),
                next.getErrorMessage(), next.getErrorStackTrace(), millis(next.getStartedTime()),
                millis(next.getFinishedTime()), next.getRetryCount(), millis(next.getNextRetryAt()),
                millis(next.getCancelRequestedAt()), next.getUpdatedTime().toEpochMilli(), next.getVersion(),
                millis(next.getTimeoutAt()), millis(next.getDeadAt()), next.getLastFencingToken(),
                millis(next.getNextDispatchAt()), next.getDelayReason() == null ? null : next.getDelayReason().name(),
                next.getDelayCount(), next.getRejectionReason() == null ? null : next.getRejectionReason().name(),
                previous.getId(), previous.getExecutionId(),
                previous.getCurrentAttemptNo(),
                previous.getStatus(), previous.getVersion(), previous.getLastFencingToken());
        if (changed != 1) {
            throw new org.springframework.dao.OptimisticLockingFailureException("Task changed: " + previous.getId());
        }
    }

    private void requireBacklogRoom(BucketWriteScope scope) {
        if (admissionEnabled && !backlogHasRoom(scope.getBucketId())) {
            writeGuard().beforeCommit(scope, true);
            throw new DelayedBacklogFullException(scope.getBucketId());
        }
    }

    /** Cluster gauge from the persisted Bucket counters, sampled outside admission transactions. */
    public long delayedTaskCount() {
        return jdbc.queryForObject("SELECT COALESCE(SUM(delayed_task_count),0) FROM ast_buckets", Long.class);
    }

    /** Reads the current count even if earlier Trigger reads created a repeatable-read snapshot. */
    private boolean backlogHasRoom(int bucketId) {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT b.delayed_task_count <
                    (COALESCE(c.max_delayed_tasks,GREATEST(?,c.bucket_count)) DIV c.bucket_count)
                    + IF(b.id < MOD(COALESCE(c.max_delayed_tasks,GREATEST(?,c.bucket_count)), c.bucket_count), 1, 0)
                FROM ast_buckets b JOIN ast_cluster_config c ON c.id=1
                WHERE b.id=? FOR UPDATE OF b
                """, Boolean.class, DelayedBacklog.DEFAULT_LIMIT, DelayedBacklog.DEFAULT_LIMIT, bucketId));
    }

    private void updateDelayedCount(BucketWriteScope scope, TaskData previous, TaskData next) {
        boolean wasDelayed = "DELAYED".equals(previous.getStatus());
        boolean isDelayed = "DELAYED".equals(next.getStatus());
        if (wasDelayed != isDelayed) {
            int delta = isDelayed ? 1 : -1;
            if (jdbc.update("""
                    UPDATE ast_buckets SET delayed_task_count=delayed_task_count+?
                    WHERE id=? AND owner_broker_id=? AND owner_instance_id=? AND epoch=?
                        AND delayed_task_count+? >= 0
                    """, delta, scope.getBucketId(), scope.getBrokerId(), scope.getInstanceId(),
                    scope.getEpoch(), delta) != 1) {
                throw new org.springframework.dao.OptimisticLockingFailureException(
                        "Could not reconcile DELAYED transition for Bucket " + scope.getBucketId());
            }
        }
    }

    /** Tasks whose configured total lifetime has elapsed, including time in RETRY_WAIT. */
    public List<TaskData> expiredTasks(Instant now, int limit) {
        return expiredTaskCandidates(now, limit).stream().map(ScopedTaskCandidate::getTask).toList();
    }

    public List<TaskData> activeTasks() {
        return activeTaskCandidates().stream().map(ScopedTaskCandidate::getTask).toList();
    }

    public List<TaskData> expiredCancellations(Instant now, long graceMillis, int limit) {
        return expiredCancellationCandidates(now, graceMillis, limit).stream().map(ScopedTaskCandidate::getTask).toList();
    }

    public List<ScopedTaskCandidate> dueRetryTaskCandidates(Instant now, int limit) {
        return scopedTasks("t.status='RETRY_WAIT' AND t.next_retry_at_ms<=? "
                + "AND (t.timeout_at_ms IS NULL OR t.timeout_at_ms>?) ORDER BY t.next_retry_at_ms,t.id LIMIT ?",
                now.toEpochMilli(), now.toEpochMilli(), limit);
    }

    /** Captures one database-owned READY page. Callers must check each captured local scope before dispatch. */
    public List<ScopedTaskCandidate> readyTaskCandidates(Instant now, String afterTaskId, int limit) {
        String eligible = "t.status='READY' AND (t.timeout_at_ms IS NULL OR t.timeout_at_ms>?)";
        long nowMillis = now.toEpochMilli();
        return afterTaskId == null
                ? readScopedTasks(eligible + " ORDER BY t.id LIMIT ?", nowMillis, limit)
                : readTaskPage(" IGNORE INDEX (PRIMARY)", eligible + " AND t.id>? ORDER BY t.id LIMIT ?",
                        nowMillis, afterTaskId, limit);
    }

    /** Pages retries due at the start of this rotation, including candidates outside the current local grant view. */
    public List<ScopedTaskCandidate> dueRetryTaskCandidates(Instant now, Instant dueThrough, Instant afterRetryAt,
                                                           String afterTaskId, int limit) {
        String eligible = "t.status='RETRY_WAIT' AND t.next_retry_at_ms<=?"
                + " AND (t.timeout_at_ms IS NULL OR t.timeout_at_ms>?)";
        String ordered = " ORDER BY t.next_retry_at_ms,t.id LIMIT ?";
        long nowMillis = now.toEpochMilli();
        long dueMillis = Math.min(nowMillis, dueThrough.toEpochMilli());
        if (afterRetryAt == null) {
            return readScopedTasks(eligible + ordered, dueMillis, nowMillis, limit);
        }
        long afterMillis = afterRetryAt.toEpochMilli();
        return readScopedTasks(eligible + " AND (t.next_retry_at_ms>? OR (t.next_retry_at_ms=? AND t.id>?))" + ordered,
                dueMillis, nowMillis, afterMillis, afterMillis, Objects.requireNonNull(afterTaskId), limit);
    }

    /** Pages database-owned delayed tasks. Each event must revalidate the captured local grant and row version. */
    public List<ScopedTaskCandidate> dueDelayedTaskCandidates(Instant dueThrough, Instant afterDueAt,
                                                             String afterTaskId, int limit) {
        if (limit < 1 || (afterDueAt == null) != (afterTaskId == null)) {
            throw new IllegalArgumentException("Delay scan requires a positive limit and complete cursor");
        }
        if (!permitted.getAsBoolean()) {
            return List.of();
        }
        String eligible = "t.status='DELAYED' AND t.next_dispatch_at_ms<=LEAST(?," + DATABASE_NOW_MS + ")";
        String ordered = " ORDER BY t.next_dispatch_at_ms,t.id LIMIT ?";
        long cutoff = Objects.requireNonNull(dueThrough, "Delay scan cutoff required").toEpochMilli();
        if (afterDueAt == null) {
            return readScopedTasks(eligible + ordered, cutoff, limit);
        }
        long afterMillis = afterDueAt.toEpochMilli();
        return readScopedTasks(eligible
                + " AND (t.next_dispatch_at_ms>? OR (t.next_dispatch_at_ms=? AND t.id>?))" + ordered,
                cutoff, afterMillis, afterMillis, afterTaskId, limit);
    }

    /** A negative advisory probe skips five scans for one tick. Never grants ownership. */
    public boolean hasMaintenanceWork() {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM ast_tasks WHERE status IN
                    ('READY','DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','RETRY_WAIT','DELAYED'))
                """, Boolean.class));
    }

    public List<ScopedTaskCandidate> expiredTaskCandidates(Instant now, int limit) {
        return scopedTasks("t.timeout_at_ms IS NOT NULL AND t.timeout_at_ms<=? "
                + "AND t.status IN ('READY','DISPATCHING','DISPATCHED','RUNNING','RETRY_WAIT','DELAYED') "
                + "ORDER BY t.timeout_at_ms,t.id LIMIT ?", now.toEpochMilli(), limit);
    }

    public List<ScopedTaskCandidate> activeTaskCandidates() {
        return scopedTasks("t.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED') ORDER BY t.id");
    }

    public List<ScopedTaskCandidate> expiredCancellationCandidates(Instant now, long graceMillis, int limit) {
        return scopedTasks("t.status='CANCEL_REQUESTED' AND t.cancel_requested_at_ms<=? "
                + "ORDER BY t.cancel_requested_at_ms,t.id LIMIT ?", now.minusMillis(graceMillis).toEpochMilli(), limit);
    }

    private List<ScopedTaskCandidate> scopedTasks(String predicate, Object... args) {
        return readScopedTasks(predicate, args).stream()
                .filter(candidate -> authorization.isCurrent(candidate.getScope())).toList();
    }

    private List<ScopedTaskCandidate> readScopedTasks(String predicate, Object... args) {
        return readTaskPage("", predicate, args);
    }

    // Avoid scanning a long historical PK suffix on READY continuation pages. Keep the job_id
    // access path available if MySQL starts from the owner instead of the Task status index.
    private List<ScopedTaskCandidate> readTaskPage(String indexHint, String predicate, Object... args) {
        if (session == null) {
            return List.of();
        }
        Object[] parameters = new Object[args.length + 2];
        parameters[0] = brokerId;
        parameters[1] = session.getInstanceId();
        System.arraycopy(args, 0, parameters, 2, args.length);
        var candidates = jdbc.query("SELECT t.*,r.bucket_id AS scope_bucket,b.epoch AS scope_epoch "
                + "FROM ast_tasks t" + indexHint + " JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id "
                + "JOIN ast_buckets b ON b.id=r.bucket_id WHERE r.broker_id=? AND b.owner_broker_id=r.broker_id "
                + "AND b.owner_instance_id=? AND r.owner_epoch=b.epoch AND b.state IN ('ACTIVE','DRAINING') "
                + "AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AND " + predicate,
                (rs, index) -> new ScopedTaskCandidate(mapTask(rs), new BucketWriteScope(
                        rs.getInt("scope_bucket"), brokerId, session.getInstanceId(), rs.getLong("scope_epoch"))), parameters);
        return candidates.isEmpty() || session.isValid() ? candidates : List.of();
    }

    private RetryPolicy retryPolicy(String taskId) {
        return jdbc.queryForObject("SELECT COALESCE(j.configuration,v.configuration) AS configuration "
                        + "FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                        + "JOIN ast_runs r ON r.id=j.run_id "
                        + "JOIN ast_trigger_revisions v ON v.trigger_id=r.trigger_id AND v.revision=r.revision "
                        + "WHERE t.id=?", (rs, index) -> RetryPolicy.fromJson(
                                Json.read(rs.getString("configuration"), JsonNode.class).get("retry")), taskId);
    }

    private String aggregate(LockedTask locked, TaskData task, Instant eventTime) {
        // The Run and Job are already locked. Only broadcasts have multiple task targets.
        String logicalState = "DELAYED".equals(task.getStatus())
                ? (task.getNextRetryAt() == null ? "READY" : "RETRY_WAIT") : task.getStatus();
        List<String> states = task.getTargetWorkerId() == null
                ? List.of(logicalState)
                : jdbc.query("""
                SELECT CASE WHEN status='DELAYED' AND next_retry_at_ms IS NOT NULL THEN 'RETRY_WAIT'
                    WHEN status='DELAYED' THEN 'READY' ELSE status END
                FROM ast_tasks WHERE job_id=? ORDER BY id FOR UPDATE
                """,
                (rs, row) -> rs.getString(1), task.getJobId());
        String jobStatus;
        if (states.contains("UNKNOWN")) {
            jobStatus = "UNKNOWN";
        } else if (states.stream().allMatch("SUCCESS"::equals)) {
            jobStatus = "SUCCESS";
        } else if (states.stream().allMatch(this::taskTerminal)) {
            jobStatus = "FAILED";
        } else if (states.contains("RUNNING")) {
            jobStatus = "RUNNING";
        } else if (states.contains("CANCEL_REQUESTED")) {
            jobStatus = "CANCEL_REQUESTED";
        } else if (states.contains("DISPATCHING")) {
            jobStatus = "DISPATCHING";
        } else if (states.contains("DISPATCHED")) {
            jobStatus = "DISPATCHED";
        } else if (states.contains("RETRY_WAIT")) {
            jobStatus = "RETRY_WAIT";
        } else {
            jobStatus = "READY";
        }
        String jobError = "FAILED".equals(jobStatus) ? errorForJob(task.getJobId()) : task.getErrorMessage();
        String result = "SUCCESS".equals(jobStatus) && states.size() == 1 ? task.getResult() : null;
        observations.aggregate("job_aggregated", locked.runId, task, jobStatus, false);
        if (locked.workflow) {
            jdbc.update("UPDATE ast_jobs SET status=?, result=?, error_message=? WHERE id=?",
                    jobStatus, result, jobError, task.getJobId());
            return advanceWorkflow(locked.runId, task.getFinishedTime() == null ? Instant.now() : task.getFinishedTime());
        }
        boolean completed = !terminal(locked.runStatus) && terminal(jobStatus);
        jdbc.update("""
                UPDATE ast_runs r JOIN ast_jobs j ON j.run_id=r.id
                SET j.status=?,j.result=?,j.error_message=?,r.status=?,r.finished_at_ms=?,
                    r.feedback_completed_at_ms=COALESCE(r.feedback_completed_at_ms,?),
                    r.schedule_feedback_consumed=IF(? AND r.occurrence_id IS NULL,TRUE,r.schedule_feedback_consumed)
                WHERE r.id=? AND j.id=?
                """, jobStatus, result, jobError, jobStatus, terminal(jobStatus) ? millis(task.getFinishedTime()) : null,
                completed ? eventTime.toEpochMilli() : null, completed, locked.runId, task.getJobId());
        return jobStatus;
    }

    private String advanceWorkflow(String runId, Instant now) {
        jdbc.query("SELECT id FROM ast_runs WHERE id=? FOR UPDATE", (rs, row) -> rs.getString(1), runId);
        List<WorkflowRunContext> contexts = jdbc.query("SELECT r.workflow_id,r.workflow_revision,v.configuration "
                        + "FROM ast_runs r JOIN ast_workflow_revisions v ON v.workflow_id=r.workflow_id "
                        + "AND v.revision=r.workflow_revision WHERE r.id=?",
                (rs, row) -> new WorkflowRunContext(rs.getString("workflow_id"),
                        rs.getInt("workflow_revision"), rs.getString("configuration")), runId);
        if (contexts.isEmpty()) {
            throw new IllegalStateException("Workflow revision disappeared from Run");
        }
        JsonNode graph = Json.read(contexts.get(0).configuration, JsonNode.class);
        boolean changed;
        do {
            changed = false;
            for (JsonNode node : graph.path("nodes")) {
                String key = node.path("nodeKey").asText();
                List<String> predecessors = new java.util.ArrayList<>();
                for (JsonNode edge : graph.path("edges")) {
                    if (key.equals(edge.path("targetNodeKey").asText())) {
                        predecessors.add(edge.path("sourceNodeKey").asText());
                    }
                }
                List<String> predecessorStates = new java.util.ArrayList<>();
                for (String predecessor : predecessors) {
                    List<String> states = jdbc.query("SELECT status FROM ast_jobs WHERE run_id=? AND node_key=? FOR UPDATE",
                            (rs, row) -> rs.getString(1), runId, predecessor);
                    predecessorStates.add(states.isEmpty() ? "WAITING" : states.get(0));
                }
                List<String> states = jdbc.query("SELECT status FROM ast_jobs WHERE run_id=? AND node_key=? FOR UPDATE",
                        (rs, row) -> rs.getString(1), runId, key);
                if (states.isEmpty() || !"WAITING".equals(states.get(0))) {
                    continue;
                }
                if (predecessorStates.stream().allMatch("SUCCESS"::equals)) {
                    String type = node.path("type").asText();
                    if ("EXECUTOR".equals(type)) {
                        String executor = node.path("executor").toString();
                        jdbc.update("UPDATE ast_jobs SET status='READY' WHERE run_id=? AND node_key=? AND status='WAITING'",
                                runId, key);
                        String jobId = jdbc.queryForObject("SELECT id FROM ast_jobs WHERE run_id=? AND node_key=?",
                                String.class, runId, key);
                        insertNodeTask(runId, jobId, executor, now);
                    } else {
                        jdbc.update("UPDATE ast_jobs SET status='SUCCESS' WHERE run_id=? AND node_key=? AND status='WAITING'",
                                runId, key);
                    }
                    changed = true;
                } else if (predecessorStates.stream().allMatch(this::workflowNodeTerminal)
                        && predecessorStates.stream().anyMatch(value -> !"SUCCESS".equals(value))) {
                    jdbc.update("UPDATE ast_jobs SET status='BLOCKED',error_message='A predecessor did not succeed' "
                                    + "WHERE run_id=? AND node_key=? AND status='WAITING'", runId, key);
                    changed = true;
                }
            }
        } while (changed);

        List<String> nodeStates = jdbc.query("SELECT status FROM ast_jobs WHERE run_id=? ORDER BY id FOR UPDATE",
                (rs, row) -> rs.getString(1), runId);
        String status;
        if (nodeStates.contains("UNKNOWN")) {
            status = "UNKNOWN";
        } else if (nodeStates.stream().allMatch("SUCCESS"::equals)) {
            status = "SUCCESS";
        } else if (nodeStates.stream().allMatch(this::workflowNodeTerminal)) {
            status = "FAILED";
        } else if (nodeStates.contains("RUNNING")) {
            status = "RUNNING";
        } else if (nodeStates.contains("RETRY_WAIT")) {
            status = "RETRY_WAIT";
        } else if (nodeStates.contains("DISPATCHED")) {
            status = "DISPATCHED";
        } else if (nodeStates.contains("DISPATCHING")) {
            status = "DISPATCHING";
        } else {
            status = "READY";
        }
        Long finished = terminal(status) ? now.toEpochMilli() : null;
        jdbc.update("UPDATE ast_runs SET status=?,finished_at_ms=? WHERE id=?", status, finished, runId);
        return status;
    }

    private boolean workflowNodeTerminal(String status) {
        return "SUCCESS".equals(status) || "FAILED".equals(status) || "BLOCKED".equals(status);
    }

    private void insertNodeTask(String runId, String jobId, String configuration, Instant now) {
        String taskId = UUID.randomUUID().toString();
        String executionId = UUID.randomUUID().toString();
        jdbc.update("INSERT INTO ast_tasks(id,job_id,execution_id,status,created_at_ms,updated_at_ms,timeout_at_ms) "
                        + "VALUES (?,?,?,?,?,?, "
                        + "CASE WHEN COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(?, '$.timeoutMillis')) AS SIGNED),0)>0 "
                        + "THEN ?+CAST(JSON_UNQUOTE(JSON_EXTRACT(?, '$.timeoutMillis')) AS SIGNED) ELSE NULL END)",
                taskId, jobId, executionId, stateMachine.initialState(), now.toEpochMilli(),
                now.toEpochMilli(), configuration, now.toEpochMilli(), configuration);
        observations.created(runId, jobId, taskId, executionId);
    }

    private String errorForJob(String jobId) {
        List<String> errors = jdbc.query("SELECT error_message FROM ast_tasks WHERE job_id=? AND status IN ('FAILED','DEAD') "
                        + "AND error_message IS NOT NULL ORDER BY id LIMIT 1",
                (rs, row) -> rs.getString(1), jobId);
        return errors.isEmpty() ? null : errors.get(0);
    }

    private boolean taskTerminal(String state) {
        return terminal(state) || "DEAD".equals(state);
    }

    private boolean terminal(String state) {
        return state.equals("SUCCESS") || state.equals("FAILED");
    }

    private TriggerData trigger(String id, boolean lock) {
        List<TriggerData> rows = jdbc.query("SELECT * FROM ast_triggers WHERE id=?" + (lock ? " FOR UPDATE" : ""),
                (rs, index) -> new TriggerData(rs.getString("id"), rs.getString("name"), rs.getString("draft"),
                        rs.getObject("published_revision", Integer.class), rs.getBoolean("enabled"),
                        time(rs, "created_at_ms"), time(rs, "updated_at_ms")), id);
        if (rows.isEmpty()) {
            throw new NoSuchElementException("Trigger not found: " + id);
        }
        return rows.get(0);
    }

    private RunData readRun(String id) {
        List<RunData> rows = jdbc.query("""
                SELECT r.*, v.configuration,b.owner_instance_id AS scope_instance,b.epoch AS scope_epoch,
                       b.owner_broker_id AS scope_broker,b.state AS scope_state,b.lease_expire_at_ms AS scope_expiry,
                       CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AS scope_now
                FROM ast_runs r JOIN ast_trigger_revisions v
                ON v.trigger_id=r.trigger_id AND v.revision=r.revision
                JOIN ast_buckets b ON b.id=r.bucket_id WHERE r.id=?
                """, (rs, index) -> new RunData(rs.getString("id"), rs.getString("trigger_id"), rs.getInt("revision"),
                rs.getString("configuration"), rs.getString("status"), rs.getString("occurrence_id"),
                rs.getString("workflow_id"), rs.getObject("workflow_revision", Integer.class),
                time(rs, "created_at_ms"), time(rs, "finished_at_ms"),
                jobs(id), rs.getInt("bucket_id"), rs.getString("broker_id"),
                rs.getObject("owner_epoch", Long.class), brokerId.equals(rs.getString("scope_broker"))
                        && brokerId.equals(rs.getString("broker_id"))
                        && rs.getLong("owner_epoch") == rs.getLong("scope_epoch")
                        && rs.getLong("scope_expiry") > rs.getLong("scope_now")
                        && List.of("ACTIVE", "DRAINING").contains(rs.getString("scope_state"))
                        ? snapshotScope(rs.getInt("bucket_id"), rs.getString("scope_instance"),
                                rs.getLong("scope_epoch")) : null), id);
        if (rows.isEmpty()) {
            throw new NoSuchElementException("Run not found: " + id);
        }
        return rows.get(0);
    }

    private List<JobData> jobs(String runId) {
        return jdbc.query("SELECT * FROM ast_jobs WHERE run_id=? ORDER BY id", (rs, index) -> {
            String jobId = rs.getString("id");
            return new JobData(jobId, runId, rs.getString("status"), rs.getString("result"), rs.getString("error_message"),
                    rs.getString("node_key"), rs.getString("node_type"), rs.getString("configuration"),
                    jdbc.query("SELECT * FROM ast_tasks WHERE job_id=? ORDER BY target_worker_id,id",
                            (task, number) -> mapTask(task), jobId));
        }, runId);
    }

    private static final class LockedTask {
        final String runId;
        final TaskData task;

        final String runStatus;
        final boolean workflow;
        final boolean manualExecution;

        LockedTask(String runId, TaskData task, String runStatus, boolean workflow, boolean manualExecution) {
            this.runId = runId;
            this.task = task;
            this.runStatus = runStatus;
            this.workflow = workflow;
            this.manualExecution = manualExecution;
        }
    }

    private LockedTask lockScopedTask(String id, BucketWriteScope scope, boolean manual) {
        // Only Run is locked by this read. The immutable links locate it without acquiring
        // Task or Job locks before their parent. Validate both links again under child locks.
        List<String[]> rows = jdbc.query("""
                SELECT r.id,j.id,r.broker_id,r.owner_epoch,r.status,r.workflow_id
                FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id
                WHERE t.id=? AND r.bucket_id=? FOR UPDATE OF r
                """, (rs, index) -> new String[] {rs.getString(1), rs.getString(2), rs.getString(3),
                        rs.getString(4), rs.getString(5), rs.getString(6)}, id, scope.getBucketId());
        if (rows.isEmpty()) {
            if (Boolean.TRUE.equals(jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM ast_tasks t "
                    + "JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id "
                    + "WHERE t.id=? AND r.bucket_id<>?)", Boolean.class, id, scope.getBucketId()))) {
                throw new BrokerFencedException("Task belongs to another Bucket");
            }
            return null;
        }
        String[] row = rows.get(0);
        if (!manual && (!brokerId.equals(row[2]) || !Long.toString(scope.getEpoch()).equals(row[3]))) {
            throw new BrokerFencedException("Run is not bound to the captured Bucket grant");
        }
        List<Boolean> manualRetries = jdbc.query("""
                SELECT EXISTS(SELECT 1 FROM ast_task_manual_retries WHERE task_id=?)
                FROM ast_jobs WHERE id=? AND run_id=? FOR UPDATE
                """, (rs, index) -> rs.getBoolean(1), id, row[1], row[0]);
        if (manualRetries.isEmpty()) {
            return null;
        }
        return jdbc.query("SELECT * FROM ast_tasks WHERE id=? AND job_id=? FOR UPDATE",
                (rs, index) -> new LockedTask(row[0], mapTask(rs), row[4],
                        row[5] != null, manualRetries.get(0)), id, row[1])
                .stream().findFirst().orElse(null);
    }

    private boolean manualRunQuiescent(TaskData task) {
        String runId = jdbc.queryForObject("SELECT run_id FROM ast_jobs WHERE id=?", String.class, task.getJobId());
        // Admission follows the Run lock using current reads, not the repeatable-read snapshot
        // established before that lock. Another admission may have reopened the Run meanwhile.
        String status = jdbc.queryForObject("SELECT status FROM ast_runs WHERE id=? FOR UPDATE", String.class, runId);
        if (!"FAILED".equals(status)) {
            return false;
        }
        List<String> jobs = jdbc.query("SELECT status FROM ast_jobs WHERE run_id=? ORDER BY id FOR UPDATE",
                (rs, row) -> rs.getString(1), runId);
        List<String> tasks = jdbc.query("SELECT t.status FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                + "WHERE j.run_id=? ORDER BY t.id FOR UPDATE", (rs, row) -> rs.getString(1), runId);
        List<String> history = jdbc.query("SELECT a.status FROM ast_task_attempts a "
                + "JOIN ast_tasks t ON t.id=a.task_id JOIN ast_jobs j ON j.id=t.job_id "
                + "WHERE j.run_id=? ORDER BY a.task_id,a.attempt_no FOR UPDATE", (rs, row) -> rs.getString(1), runId);
        return jobs.stream().allMatch(this::workflowNodeTerminal)
                && tasks.stream().allMatch(this::taskTerminal)
                && history.stream().allMatch(value -> List.of("SUCCESS", "FAILED", "TIMED_OUT", "LOST").contains(value));
    }

    private Instant manualDeadline(String taskId, Instant now) {
        String configuration = jdbc.queryForObject("SELECT COALESCE(j.configuration,v.configuration) "
                + "FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id "
                + "JOIN ast_trigger_revisions v ON v.trigger_id=r.trigger_id AND v.revision=r.revision "
                + "WHERE t.id=?", String.class, taskId);
        long timeout = Json.read(configuration, JsonNode.class).path("timeoutMillis").asLong(0);
        return timeout <= 0 ? null : dev.asteria.storage.retry.RetryDelayCalculator.nextRetryAt(now, timeout);
    }

    private void recordManualRetry(TaskData previous, TaskData next, TaskEvent event) {
        String runId = jdbc.queryForObject("SELECT run_id FROM ast_jobs WHERE id=?", String.class, previous.getJobId());
        String previousBroker = jdbc.queryForObject("SELECT broker_id FROM ast_runs WHERE id=?", String.class, runId);
        jdbc.update("""
                INSERT INTO ast_task_manual_retries(id,task_id,requested_at_ms,broker_id,previous_broker_id,
                    reason,`operator`,source_version,previous_attempt_no,previous_dead_at_ms,
                    previous_error_message,previous_timeout_at_ms,timeout_at_ms)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, UUID.randomUUID().toString(), previous.getId(), event.getNow().toEpochMilli(), brokerId,
                previousBroker, event.getManualReason(), event.getOperator(), previous.getVersion(),
                previous.getCurrentAttemptNo(), millis(previous.getDeadAt()), previous.getErrorMessage(),
                millis(previous.getTimeoutAt()), millis(next.getTimeoutAt()));
        jdbc.update("UPDATE ast_runs SET broker_id=? WHERE id=?", brokerId, runId);
    }

    private void bindManualAttempt(String taskId, int attemptNo) {
        List<String> operations = jdbc.query("SELECT id FROM ast_task_manual_retries WHERE task_id=? "
                + "ORDER BY source_version DESC LIMIT 1", (rs, row) -> rs.getString(1), taskId);
        if (!operations.isEmpty()) {
            jdbc.update("UPDATE ast_task_manual_retries SET attempt_no=? WHERE id=? AND attempt_no IS NULL",
                    attemptNo, operations.get(0));
        }
    }

    private void restoreWorkflowDependents(TaskData task) {
        List<String> graphs = jdbc.query("SELECT v.configuration FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id "
                + "JOIN ast_workflow_revisions v ON v.workflow_id=r.workflow_id AND v.revision=r.workflow_revision "
                + "WHERE j.id=?", (rs, row) -> rs.getString(1), task.getJobId());
        if (graphs.isEmpty()) {
            return;
        }
        String runId = jdbc.queryForObject("SELECT run_id FROM ast_jobs WHERE id=?", String.class, task.getJobId());
        String node = jdbc.queryForObject("SELECT node_key FROM ast_jobs WHERE id=?", String.class, task.getJobId());
        JsonNode graph = Json.read(graphs.get(0), JsonNode.class);
        java.util.Set<String> visited = new java.util.HashSet<>();
        java.util.ArrayDeque<String> queue = new java.util.ArrayDeque<>();
        queue.add(node);
        while (!queue.isEmpty()) {
            String source = queue.removeFirst();
            for (JsonNode edge : graph.path("edges")) {
                String target = edge.path("targetNodeKey").asText();
                if (source.equals(edge.path("sourceNodeKey").asText()) && visited.add(target)) {
                    queue.addLast(target);
                    jdbc.update("UPDATE ast_jobs j SET j.status='WAITING',j.error_message=NULL "
                            + "WHERE j.run_id=? AND j.node_key=? AND j.status='BLOCKED' "
                            + "AND NOT EXISTS(SELECT 1 FROM ast_tasks t WHERE t.job_id=j.id)", runId, target);
                }
            }
        }
    }

    private TaskData mapTask(ResultSet rs) throws SQLException {
        String reason = rs.getString("delay_reason");
        String rejection = rs.getString("rejection_reason");
        return new TaskData(rs.getString("id"), rs.getString("job_id"), rs.getString("execution_id"),
                rs.getInt("current_attempt_no"), rs.getString("worker_id"),
                rs.getString("target_worker_id"), rs.getString("status"),
                rs.getString("result"), rs.getString("error_message"), rs.getString("error_stack_trace"),
                time(rs, "created_at_ms"), time(rs, "started_at_ms"), time(rs, "finished_at_ms"),
                rs.getInt("retry_count"), time(rs, "timeout_at_ms"), time(rs, "cancel_requested_at_ms"),
                time(rs, "updated_at_ms"), rs.getLong("version"), time(rs, "next_retry_at_ms"), time(rs, "dead_at_ms"),
                rs.getLong("last_fencing_token"), time(rs, "next_dispatch_at_ms"),
                reason == null ? null : DelayReason.valueOf(reason), rs.getLong("delay_count"),
                rejection == null ? null : RejectionReason.valueOf(rejection));
    }

    private static Instant time(ResultSet rs, String column) throws SQLException {
        Long value = rs.getObject(column, Long.class);
        return value == null ? null : Instant.ofEpochMilli(value);
    }

    private String publishedConfiguration(String triggerId, int revision) {
        return jdbc.queryForObject("SELECT configuration FROM ast_trigger_revisions WHERE trigger_id=? AND revision=?",
                String.class, triggerId, revision);
    }

    private RunData createRunRecords(String triggerId, int revision, String occurrenceId, Instant now,
                                     List<String> broadcastTargets, BucketWriteScope scope, String configuration,
                                     boolean noScheduleFeedback) {
        JsonNode triggerConfiguration = Json.read(configuration, JsonNode.class);
        String workflowId = "WORKFLOW".equals(triggerConfiguration.path("targetType").asText("EXECUTOR"))
                ? triggerConfiguration.path("workflowId").asText() : null;
        Integer workflowRevision = workflowId == null ? null : triggerConfiguration.path("workflowRevision").asInt();
        String runId = UUID.randomUUID().toString();
        String jobId = UUID.randomUUID().toString();
        boolean emptyBroadcast = broadcastTargets != null && broadcastTargets.isEmpty();
        int bucketId = occurrenceId == null ? buckets.bucketFor(triggerId)
                : scope.getBucketId(); // Checked by the locked Occurrence read and claim CAS.
        if (bucketId != scope.getBucketId()) {
            throw new BrokerFencedException("Run bucket does not match captured scope");
        }
        // CRON and FIXED_RATE advance at planning time. Only FIXED_DELAY needs a completion consumer.
        jdbc.update("INSERT INTO ast_runs(id,trigger_id,revision,occurrence_id,workflow_id,workflow_revision,status,"
                        + "created_at_ms,bucket_id,broker_id,owner_epoch,schedule_feedback_consumed) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                runId, triggerId, revision, occurrenceId, workflowId, workflowRevision,
                emptyBroadcast ? "FAILED" : "READY", now.toEpochMilli(), bucketId, brokerId, scope.getEpoch(),
                noScheduleFeedback);
        if (workflowId != null) {
            createWorkflowJobs(runId, workflowId, workflowRevision, now);
            advanceWorkflow(runId, now);
            RunData workflowRun = readRun(runId);
            if (terminal(workflowRun.getStatus())) {
                String completedJobId = jdbc.queryForObject(
                        "SELECT id FROM ast_jobs WHERE run_id=? ORDER BY id LIMIT 1", String.class, runId);
                scheduleFeedback(completedJobId, now);
            }
            return workflowRun;
        }
        jdbc.update("INSERT INTO ast_jobs(id, run_id, status, error_message) VALUES (?, ?, ?, ?)",
                jobId, runId, emptyBroadcast ? "FAILED" : "READY", emptyBroadcast ? "Broadcast has no eligible Workers" : null);
        if (broadcastTargets == null) {
            insertTask(runId, jobId, null, triggerId, revision, now);
            // The locked revision and newly inserted Run/Job are known. Read only database-derived Task fields.
            TaskData task = jdbc.queryForObject("SELECT * FROM ast_tasks WHERE job_id=?",
                    (row, index) -> mapTask(row), jobId);
            JobData job = new JobData(jobId, runId, "READY", null, null, List.of(task));
            return new RunData(runId, triggerId, revision, configuration, "READY", occurrenceId, null, null,
                    Instant.ofEpochMilli(now.toEpochMilli()), null, List.of(job), bucketId, brokerId, scope.getEpoch(), scope);
        } else {
            for (String targetWorkerId : broadcastTargets.stream().distinct().sorted().toList()) {
                insertTask(runId, jobId, targetWorkerId, triggerId, revision, now);
            }
        }
        if (emptyBroadcast) {
            jdbc.update("UPDATE ast_runs SET finished_at_ms=?,feedback_completed_at_ms=?, "
                            + "schedule_feedback_consumed=(schedule_feedback_consumed OR occurrence_id IS NULL) WHERE id=?",
                    now.toEpochMilli(), now.toEpochMilli(), runId);
        }
        return readRun(runId);
    }

    private void createWorkflowJobs(String runId, String workflowId, int revision, Instant now) {
        String configuration = jdbc.queryForObject("SELECT configuration FROM ast_workflow_revisions "
                + "WHERE workflow_id=? AND revision=?", String.class, workflowId, revision);
        JsonNode graph = Json.read(configuration, JsonNode.class);
        for (JsonNode node : graph.path("nodes")) {
            String type = node.path("type").asText();
            String state = "START".equals(type) ? "SUCCESS" : "WAITING";
            String executor = "EXECUTOR".equals(type) ? node.path("executor").toString() : null;
            jdbc.update("INSERT INTO ast_jobs(id,run_id,status,node_key,node_type,configuration,error_message) "
                            + "VALUES (?,?,?,?,?,?,NULL)", UUID.randomUUID().toString(), runId, state,
                    node.path("nodeKey").asText(), type, executor);
        }
    }

    private void insertTask(String runId, String jobId, String targetWorkerId, String triggerId,
                            int revision, Instant now) {
        String taskId = UUID.randomUUID().toString();
        String executionId = UUID.randomUUID().toString();
        int inserted = jdbc.update("""
                INSERT INTO ast_tasks(id, job_id, execution_id, target_worker_id, status, created_at_ms, updated_at_ms, timeout_at_ms)
                SELECT ?, ?, ?, ?, ?, ?, ?, CASE
                    WHEN COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(configuration, '$.timeoutMillis')) AS SIGNED), 0) > 0
                    THEN ? + CAST(JSON_UNQUOTE(JSON_EXTRACT(configuration, '$.timeoutMillis')) AS SIGNED)
                    ELSE NULL END
                FROM ast_trigger_revisions WHERE trigger_id=? AND revision=?
                """, taskId, jobId, executionId, targetWorkerId,
                stateMachine.initialState(), now.toEpochMilli(), now.toEpochMilli(), now.toEpochMilli(),
                triggerId, revision);
        if (inserted == 1) {
            observations.created(runId, jobId, taskId, executionId);
        }
    }

    private void scheduleFeedback(String jobId, Instant completedAt) {
        jdbc.update("UPDATE ast_runs r JOIN ast_jobs j ON j.run_id=r.id "
                + "SET r.feedback_completed_at_ms=COALESCE(r.feedback_completed_at_ms, ?), "
                + "r.schedule_feedback_consumed=IF(r.occurrence_id IS NULL,TRUE,r.schedule_feedback_consumed) "
                + "WHERE j.id=? AND r.status IN ('SUCCESS','FAILED')", completedAt.toEpochMilli(), jobId);
    }

    /** Consumes bounded first-completion facts under the Schedule Bucket grant. */
    public int consumeScheduleFeedback(int limit) {
        if (limit < 1 || session == null) {
            return 0;
        }
        List<FeedbackCandidate> candidates = jdbc.query("""
                SELECT r.id,s.id,s.trigger_id,s.bucket_id,b.epoch
                FROM ast_runs r JOIN ast_occurrences o ON o.id=r.occurrence_id
                JOIN ast_schedules s ON s.id=o.schedule_id JOIN ast_buckets b ON b.id=s.bucket_id
                WHERE r.schedule_feedback_consumed=FALSE AND r.feedback_completed_at_ms IS NOT NULL
                  AND b.owner_broker_id=? AND b.owner_instance_id=? AND b.state IN ('ACTIVE','DRAINING')
                  AND b.lease_expire_at_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)
                ORDER BY r.feedback_completed_at_ms,r.id LIMIT ?
                """, (rs, row) -> new FeedbackCandidate(rs.getString(1), rs.getString(2), rs.getString(3),
                        new BucketWriteScope(rs.getInt(4), brokerId, session.getInstanceId(), rs.getLong(5))),
                brokerId, session.getInstanceId(), limit);
        if (candidates.isEmpty() || !session.isValid()) {
            return 0;
        }
        int consumed = 0;
        for (FeedbackCandidate candidate : candidates) {
            try {
                Boolean applied = transaction.execute(status -> consumeFeedback(candidate));
                if (Boolean.TRUE.equals(applied)) {
                    consumed++;
                }
            } catch (BrokerFencedException fenced) {
                // A later owner may safely resume this pending fact.
            }
        }
        return consumed;
    }

    private boolean consumeFeedback(FeedbackCandidate candidate) {
        writeGuard().lock(candidate.scope, false);
        TriggerData trigger = trigger(candidate.triggerId, true);
        List<FixedDelayContext> schedules = jdbc.query("SELECT s.id,s.interval_ms,s.enabled,? AS trigger_enabled,"
                        + "s.revision=? AS current_revision FROM ast_schedules s WHERE s.id=? AND s.bucket_id=? FOR UPDATE",
                (rs, row) -> new FixedDelayContext(rs.getString(1), rs.getLong(2), rs.getBoolean(3),
                        rs.getBoolean(4), rs.getBoolean(5)), trigger.isEnabled(), trigger.getPublishedRevision(),
                candidate.scheduleId, candidate.scope.getBucketId());
        if (schedules.isEmpty()) {
            return false;
        }
        List<Long> completed = jdbc.query("SELECT feedback_completed_at_ms FROM ast_runs WHERE id=? "
                        + "AND schedule_feedback_consumed=FALSE AND feedback_completed_at_ms IS NOT NULL FOR UPDATE",
                (rs, row) -> rs.getLong(1), candidate.runId);
        if (completed.isEmpty()) {
            return false;
        }
        jdbc.update("UPDATE ast_runs SET schedule_feedback_consumed=TRUE WHERE id=? AND schedule_feedback_consumed=FALSE",
                candidate.runId);
        FixedDelayContext context = schedules.get(0);
        String type = jdbc.queryForObject("SELECT type FROM ast_schedules WHERE id=?", String.class, candidate.scheduleId);
        if ("FIXED_DELAY".equals(type) && context.currentRevision) {
            Instant completedAt = Instant.ofEpochMilli(completed.get(0));
            Instant next = completedAt.plusMillis(context.intervalMillis);
            jdbc.update("UPDATE ast_schedules SET next_fire_time_ms=? WHERE id=?", next.toEpochMilli(), context.id);
            if (context.scheduleEnabled && context.triggerEnabled) {
                insertOccurrence(context.id, next, completedAt);
            }
        }
        writeGuard().beforeCommit(candidate.scope, false);
        return true;
    }

    private static final class FeedbackCandidate {
        private final String runId;
        private final String scheduleId;
        private final String triggerId;
        private final BucketWriteScope scope;

        private FeedbackCandidate(String runId, String scheduleId, String triggerId, BucketWriteScope scope) {
            this.runId = runId;
            this.scheduleId = scheduleId;
            this.triggerId = triggerId;
            this.scope = scope;
        }
    }

    /** Repairs only claims whose origin can be proven under this locked, newer Bucket grant. */
    private boolean recoverOccurrenceBatch(BucketWriteScope scope) {
        List<String> unproven = jdbc.query("SELECT id FROM ast_occurrences WHERE bucket_id=? "
                        + "AND status IN ('WAITING','CLAIMED') AND claim_epoch>=? ORDER BY id LIMIT 1",
                (rs, row) -> rs.getString(1), scope.getBucketId(), scope.getEpoch());
        if (!unproven.isEmpty()) {
            return blockedRecovery(scope, "Occurrence claim is not from a previous epoch: " + unproven.get(0));
        }
        Integer broken = jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences o WHERE o.bucket_id=? "
                + "AND o.status='TRIGGERED' AND NOT EXISTS(SELECT 1 FROM ast_runs r WHERE r.occurrence_id=o.id)",
                Integer.class, scope.getBucketId());
        if (broken == null || broken != 0) {
            return blockedRecovery(scope, "TRIGGERED occurrence has no Run");
        }
        List<String> candidates = jdbc.query("SELECT o.id FROM ast_occurrences o WHERE o.bucket_id=? "
                        + "AND (o.status='CLAIMED' OR (o.status='WAITING' AND EXISTS "
                        + "(SELECT 1 FROM ast_runs r WHERE r.occurrence_id=o.id))) ORDER BY o.id LIMIT 16",
                (rs, row) -> rs.getString(1), scope.getBucketId());
        for (String id : candidates) {
            List<String[]> links = jdbc.query("SELECT s.trigger_id,s.id,s.revision FROM ast_occurrences o "
                            + "JOIN ast_schedules s ON s.id=o.schedule_id WHERE o.id=?",
                    (rs, row) -> new String[] {rs.getString(1), rs.getString(2), rs.getString(3)}, id);
            if (links.isEmpty()) {
                return blockedRecovery(scope, "Occurrence has no Schedule: " + id);
            }
            String[] link = links.get(0);
            trigger(link[0], true);
            jdbc.query("SELECT id FROM ast_schedules WHERE id=? FOR UPDATE", (rs, row) -> rs.getString(1), link[1]);
            List<Object[]> occurrences = jdbc.query("SELECT status,claim_epoch,bucket_id FROM ast_occurrences "
                            + "WHERE id=? AND schedule_id=? FOR UPDATE",
                    (rs, row) -> new Object[] {rs.getString(1), rs.getObject(2, Long.class), rs.getInt(3)}, id, link[1]);
            if (occurrences.isEmpty()) {
                return blockedRecovery(scope, "Occurrence disappeared: " + id);
            }
            Object[] occurrence = occurrences.get(0);
            String state = (String) occurrence[0];
            Long epoch = (Long) occurrence[1];
            if ((int) occurrence[2] != scope.getBucketId() || buckets.bucketFor(id) != scope.getBucketId()
                    || (epoch != null && (epoch < 1 || epoch > scope.getEpoch()))
                    || ("CLAIMED".equals(state) && (epoch == null || epoch >= scope.getEpoch()))) {
                return blockedRecovery(scope, "Occurrence claim has no previous grant: " + id);
            }
            List<String[]> runs = jdbc.query("SELECT id,trigger_id,revision,bucket_id FROM ast_runs WHERE occurrence_id=?",
                    (rs, row) -> new String[] {rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4)}, id);
            if (!runs.isEmpty()) {
                String[] run = runs.get(0);
                if (runs.size() != 1 || !link[0].equals(run[1]) || !link[2].equals(run[2])
                        || Integer.parseInt(run[3]) != scope.getBucketId()) {
                    return blockedRecovery(scope, "Occurrence and Run association mismatch: " + id);
                }
                jdbc.query("SELECT id FROM ast_runs WHERE id=? FOR UPDATE", (rs, row) -> rs.getString(1), run[0]);
                int changed = jdbc.update("UPDATE ast_occurrences SET status='TRIGGERED' "
                                + "WHERE id=? AND status=? AND claim_epoch <=> ? AND bucket_id=?",
                        id, state, epoch, scope.getBucketId());
                if (changed != 1) {
                    throw new org.springframework.dao.OptimisticLockingFailureException("Occurrence changed: " + id);
                }
            } else if ("CLAIMED".equals(state)) {
                int changed = jdbc.update("UPDATE ast_occurrences SET status='WAITING',claim_epoch=NULL "
                                + "WHERE id=? AND status='CLAIMED' AND claim_epoch=? AND bucket_id=?",
                        id, epoch, scope.getBucketId());
                if (changed != 1) {
                    throw new org.springframework.dao.OptimisticLockingFailureException("Occurrence changed: " + id);
                }
            }
        }
        Integer remaining = jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences o WHERE o.bucket_id=? "
                + "AND (o.status='CLAIMED' OR (o.status='WAITING' AND EXISTS "
                + "(SELECT 1 FROM ast_runs r WHERE r.occurrence_id=o.id)))", Integer.class, scope.getBucketId());
        return remaining != null && remaining == 0;
    }

    private boolean blockedRecovery(BucketWriteScope scope, String reason) {
        System.getLogger(JdbcTaskStore.class.getName()).log(System.Logger.Level.WARNING,
                "Bucket " + scope.getBucketId() + " recovery blocked: " + reason);
        return false;
    }

    private boolean validRecoveryExecution(String runId, BucketWriteScope scope) {
        List<String> invalid = jdbc.query("""
                SELECT t.id FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id
                JOIN ast_runs r ON r.id=j.run_id
                LEFT JOIN ast_task_attempts a ON a.task_id=t.id AND a.attempt_no=t.current_attempt_no
                WHERE r.id=? AND (
                    (t.current_attempt_no>0 AND a.id IS NULL)
                    OR EXISTS(SELECT 1 FROM ast_task_attempts h WHERE h.task_id=t.id
                        AND h.attempt_no<>t.current_attempt_no AND h.status NOT IN ('SUCCESS','FAILED','TIMED_OUT','LOST'))
                    OR (t.status IN ('READY','RETRY_WAIT','DELAYED') AND a.id IS NOT NULL
                        AND a.status NOT IN ('SUCCESS','FAILED','TIMED_OUT','LOST'))
                    OR (t.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED','UNKNOWN') AND (
                        a.id IS NULL OR a.status<>t.status OR a.worker_id<>t.worker_id OR t.worker_id IS NULL
                        OR a.fencing_token IS NULL OR a.lease_expire_at_ms IS NULL
                        OR a.authorizing_bucket_epoch IS NULL OR a.authorizing_bucket_epoch<1
                        OR a.authorizing_bucket_epoch>r.owner_epoch
                        OR a.fencing_token<>t.last_fencing_token OR a.finished_at_ms IS NOT NULL
                        OR a.lease_expire_at_ms<=a.dispatched_at_ms
                        OR NOT (a.cancel_requested_at_ms <=> t.cancel_requested_at_ms)))
                ) ORDER BY t.id LIMIT 1
                """, (rs, row) -> rs.getString(1), runId);
        return invalid.isEmpty() || blockedRecovery(scope, "Task has no consistent recoverable execution grant: " + invalid.get(0));
    }

    /** Accepts one bounded batch under the current grant, without replaying an old dispatch. */
    public boolean recoverOwnedBucket(BucketWriteScope scope) {
        if (observations.telemetry().logging()) {
            observations.telemetry().event("bucket_recovery_started", "bucketId", scope.getBucketId(),
                    "bucketEpoch", scope.getEpoch());
        }
        return Boolean.TRUE.equals(transaction.execute(status -> {
            writeGuard().lock(scope, false);
            if (!recoverOccurrenceBatch(scope)) {
                writeGuard().beforeCommit(scope, false);
                return false;
            }
            Integer inconsistent = jdbc.queryForObject("""
                    SELECT
                      (SELECT COUNT(*) FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id
                       WHERE r.bucket_id=? AND r.status IN ('SUCCESS','FAILED')
                         AND j.status NOT IN ('SUCCESS','FAILED','BLOCKED'))
                    + (SELECT COUNT(*) FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id
                       JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=?
                         AND (r.status IN ('SUCCESS','FAILED') OR j.status IN ('SUCCESS','FAILED','BLOCKED'))
                         AND t.status NOT IN ('SUCCESS','FAILED','DEAD'))
                    + (SELECT COUNT(*) FROM ast_task_attempts a JOIN ast_tasks t ON t.id=a.task_id
                       JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id WHERE r.bucket_id=?
                         AND (r.status IN ('SUCCESS','FAILED') OR j.status IN ('SUCCESS','FAILED','BLOCKED')
                              OR t.status IN ('SUCCESS','FAILED','DEAD'))
                         AND a.status NOT IN ('SUCCESS','FAILED','TIMED_OUT','LOST'))
                    + (SELECT COUNT(*) FROM ast_jobs j JOIN ast_runs r ON r.id=j.run_id
                       WHERE r.bucket_id=? AND j.status NOT IN ('SUCCESS','FAILED','BLOCKED')
                         AND EXISTS(SELECT 1 FROM ast_tasks t WHERE t.job_id=j.id)
                         AND NOT EXISTS(SELECT 1 FROM ast_tasks t WHERE t.job_id=j.id
                             AND t.status NOT IN ('SUCCESS','FAILED','DEAD')))
                    + (SELECT COUNT(*) FROM ast_runs r WHERE r.bucket_id=?
                         AND r.status NOT IN ('SUCCESS','FAILED')
                         AND EXISTS(SELECT 1 FROM ast_jobs j WHERE j.run_id=r.id)
                         AND NOT EXISTS(SELECT 1 FROM ast_jobs j WHERE j.run_id=r.id
                             AND j.status NOT IN ('SUCCESS','FAILED','BLOCKED')))
                    """, Integer.class, scope.getBucketId(), scope.getBucketId(), scope.getBucketId(),
                    scope.getBucketId(), scope.getBucketId());
            if (inconsistent == null || inconsistent != 0) {
                writeGuard().beforeCommit(scope, false);
                System.getLogger(JdbcTaskStore.class.getName()).log(System.Logger.Level.WARNING,
                        "Bucket " + scope.getBucketId() + " recovery blocked: inconsistent parent/child completion facts=" + inconsistent);
                return false;
            }
            List<String> runs = jdbc.query("SELECT r.id FROM ast_runs r WHERE r.bucket_id=? "
                            + "AND r.status NOT IN ('SUCCESS','FAILED') AND (r.broker_id IS NULL OR r.broker_id<>? "
                            + "OR r.owner_epoch IS NULL OR r.owner_epoch<>? "
                            + "OR EXISTS (SELECT 1 FROM ast_jobs j JOIN ast_tasks t ON t.job_id=j.id "
                            + "WHERE j.run_id=r.id AND t.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED'))) "
                            + "ORDER BY r.id LIMIT 1",
                    (rs, row) -> rs.getString(1), scope.getBucketId(), brokerId, scope.getEpoch());
            if (!runs.isEmpty()) {
                String runId = runs.get(0);
                List<String[]> original = jdbc.query("SELECT broker_id,owner_epoch FROM ast_runs WHERE id=? FOR UPDATE",
                        (rs, row) -> new String[] {rs.getString(1), rs.getString(2)}, runId);
                if (original.isEmpty() || original.get(0)[0] == null || original.get(0)[1] == null
                        || Long.parseLong(original.get(0)[1]) > scope.getEpoch()
                        || (Long.parseLong(original.get(0)[1]) == scope.getEpoch()
                            && !brokerId.equals(original.get(0)[0]))) {
                    writeGuard().beforeCommit(scope, false);
                    return blockedRecovery(scope, "Run has no provable previous grant: " + runId);
                }
                if (!validRecoveryExecution(runId, scope)) {
                    writeGuard().beforeCommit(scope, false);
                    return false;
                }
                int accepted = jdbc.update("UPDATE ast_runs SET broker_id=?,owner_epoch=? "
                                + "WHERE id=? AND broker_id=? AND owner_epoch=?",
                        brokerId, scope.getEpoch(), runId, original.get(0)[0], Long.parseLong(original.get(0)[1]));
                // An unchanged current tuple is valid when resuming the remaining Tasks of a batch.
                if (accepted != 1 && !(brokerId.equals(original.get(0)[0])
                        && Long.parseLong(original.get(0)[1]) == scope.getEpoch())) {
                    throw new org.springframework.dao.OptimisticLockingFailureException("Run grant changed: " + runId);
                }
                List<TaskData> active = jdbc.query("SELECT t.* FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id "
                                + "WHERE j.run_id=? AND t.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED') "
                                + "ORDER BY t.id LIMIT 16", (rs, row) -> mapTask(rs), runId);
                for (TaskData task : active) {
                    TaskTransitionResult result = applyTaskEvent(TaskEvent.local(TaskEvent.Type.RESTART_UNKNOWN,
                            task, task.getWorkerId(), databaseTime(), "Broker execution ownership changed").withScope(scope));
                    if (!result.isApplied()) {
                        throw new IllegalStateException("Cannot safely recover Task " + task.getId());
                    }
                }
                String previousStatus = jdbc.queryForObject("SELECT status FROM ast_runs WHERE id=?", String.class, runId);
                String workflow = jdbc.queryForObject("SELECT workflow_id FROM ast_runs WHERE id=?", String.class, runId);
                if (workflow != null) {
                    String recoveredStatus = advanceWorkflow(runId, databaseTime());
                    if (!terminal(previousStatus) && terminal(recoveredStatus)) {
                        String jobId = jdbc.queryForObject("SELECT id FROM ast_jobs WHERE run_id=? ORDER BY id LIMIT 1", String.class, runId);
                        scheduleFeedback(jobId, databaseTime());
                    }
                }
            }
            List<String> pending = jdbc.query("SELECT r.id FROM ast_runs r WHERE r.bucket_id=? "
                            + "AND r.status NOT IN ('SUCCESS','FAILED') AND (r.broker_id IS NULL OR r.broker_id<>? "
                            + "OR r.owner_epoch IS NULL OR r.owner_epoch<>? "
                            + "OR EXISTS (SELECT 1 FROM ast_jobs j JOIN ast_tasks t ON t.job_id=j.id "
                            + "WHERE j.run_id=r.id AND t.status IN ('DISPATCHING','DISPATCHED','RUNNING','CANCEL_REQUESTED'))) "
                            + "LIMIT 1", (rs, row) -> rs.getString(1), scope.getBucketId(), brokerId, scope.getEpoch());
            writeGuard().beforeCommit(scope, false);
            return pending.isEmpty();
        }));
    }

    /** Safe restart work; tasks that might have reached a Worker are never included here. */
    public List<RunData> readyRuns(int limit) {
        List<ScopedTaskCandidate> candidates = scopedTasks("t.status='READY' ORDER BY t.id LIMIT ?", limit);
        java.util.Map<String, RunData> runs = new java.util.LinkedHashMap<>();
        for (ScopedTaskCandidate candidate : candidates) {
            RunData run = runForTask(candidate.getTask().getId());
            runs.putIfAbsent(run.getId(), run.withScope(candidate.getScope()));
        }
        return List.copyOf(runs.values());
    }

    public String getBrokerId() {
        return brokerId;
    }

    /** Checks the local gate for a previously captured scope before an external side effect. */
    public boolean isScopeCurrent(BucketWriteScope scope) {
        return scope != null && session != null && session.isValid() && permitted.getAsBoolean()
                && authorization != null && authorization.isLocallyCurrent(scope);
    }

    /** Captures a local grant for a new admission; the write transaction must still verify ACTIVE. */
    public BucketWriteScope admissionScope(int bucketId) {
        return writeGuard().requireScope(bucketId, true);
    }

    private void insertOccurrence(String scheduleId, Instant fireTime, Instant now) {
        String id = UUID.randomUUID().toString();
        jdbc.update("INSERT IGNORE INTO ast_occurrences(id,schedule_id,fire_time_ms,status,created_at_ms,bucket_id) "
                        + "VALUES (?,?,?,'WAITING',?,?)", id, scheduleId, fireTime.toEpochMilli(), now.toEpochMilli(),
                buckets.bucketFor(id));
    }

    private ScheduleData mapSchedule(ResultSet rs) throws SQLException {
        return new ScheduleData(rs.getString("id"), rs.getString("trigger_id"), rs.getInt("revision"),
                rs.getString("type"), rs.getString("cron_expression"), rs.getString("time_zone"),
                rs.getObject("interval_ms", Long.class), rs.getLong("initial_delay_ms"), rs.getBoolean("enabled"),
                time(rs, "next_fire_time_ms"), snapshotScope(rs.getInt("bucket_id"),
                        rs.getString("scope_instance"), rs.getLong("scope_epoch")));
    }

    private BucketWriteScope snapshotScope(int bucketId, String instanceId, long epoch) {
        if (session == null || authorization == null || instanceId == null || epoch <= 0
                || !session.getInstanceId().equals(instanceId)) {
            return null;
        }
        BucketWriteScope scope = new BucketWriteScope(bucketId, brokerId, instanceId, epoch);
        return authorization.isCurrent(scope) ? scope : null;
    }

    private static final class OccurrenceCandidate {
        private final String id;
        private final BucketWriteScope scope;

        private final Instant fireTime;
        private final String scheduleId;
        private final String triggerId;

        private OccurrenceCandidate(String id, BucketWriteScope scope, Instant fireTime, String scheduleId, String triggerId) {
            this.fireTime = fireTime;
            this.scheduleId = scheduleId;
            this.triggerId = triggerId;
            this.id = id;
            this.scope = scope;
        }
    }

    private static Long millis(Instant value) {
        return value == null ? null : value.toEpochMilli();
    }

    private void requireExisting(int count, String type, String id) {
        if (count == 0) {
            throw new NoSuchElementException(type + " not found: " + id);
        }
    }

    private static final class ScheduleRunContext {
        private final String triggerId;
        private final int revision;

        private final String type;

        private ScheduleRunContext(String triggerId, int revision, String type) {
            this.type = type;
            this.triggerId = triggerId;
            this.revision = revision;
        }
    }

    private static final class WorkflowRunContext {
        private final String workflowId;
        private final int workflowRevision;
        private final String configuration;

        private WorkflowRunContext(String workflowId, int workflowRevision, String configuration) {
            this.workflowId = workflowId;
            this.workflowRevision = workflowRevision;
            this.configuration = configuration;
        }
    }

    private static final class FixedDelayContext {
        private final String id;
        private final long intervalMillis;
        private final boolean scheduleEnabled;
        private final boolean triggerEnabled;
        private final boolean currentRevision;

        private FixedDelayContext(String id, long intervalMillis, boolean scheduleEnabled,
                                  boolean triggerEnabled, boolean currentRevision) {
            this.id = id;
            this.intervalMillis = intervalMillis;
            this.scheduleEnabled = scheduleEnabled;
            this.triggerEnabled = triggerEnabled;
            this.currentRevision = currentRevision;
        }
    }

}
