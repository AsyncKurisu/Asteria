package dev.asteria.storage;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;

/** Bounded, read-only Task administration queries. Writes remain in the lifecycle transaction. */
public final class JdbcTaskQueryStore {
    private static final String DETAILS = """
            SELECT t.*,r.id AS run_id,r.trigger_id,
                m.id AS manual_id,m.requested_at_ms,m.broker_id AS manual_broker_id,m.previous_broker_id,
                m.reason,m.operator,m.source_version,m.previous_attempt_no,m.previous_dead_at_ms,
                m.previous_error_message,m.previous_timeout_at_ms,m.timeout_at_ms AS manual_timeout_at_ms,
                m.attempt_no AS manual_attempt_no
            FROM ast_tasks t JOIN ast_jobs j ON j.id=t.job_id JOIN ast_runs r ON r.id=j.run_id
            LEFT JOIN ast_task_manual_retries m ON m.id=(
                SELECT newest.id FROM ast_task_manual_retries newest WHERE newest.task_id=t.id
                ORDER BY newest.source_version DESC LIMIT 1)
            """;
    private final JdbcTemplate jdbc;

    public JdbcTaskQueryStore(DataSource source) {
        jdbc = new JdbcTemplate(Objects.requireNonNull(source, "DataSource required"));
        jdbc.setQueryTimeout(5);
    }

    /** Lists DEAD Tasks by descending (deadAt, id), with [from, to) UTC time bounds. */
    public DeadTaskPage dead(String triggerId, Instant from, Instant to, String error,
                             String cursor, int limit) {
        validateLimit(limit);
        if (from != null && to != null && !from.isBefore(to)) {
            throw new IllegalArgumentException("from must be earlier than to");
        }
        Cursor position = cursor == null ? null : decode(cursor);
        StringBuilder sql = new StringBuilder(DETAILS).append(" WHERE t.status='DEAD'");
        List<Object> arguments = new ArrayList<>();
        if (triggerId != null) {
            nonblank(triggerId, "triggerId");
            sql.append(" AND r.trigger_id=?");
            arguments.add(triggerId);
        }
        if (from != null) {
            sql.append(" AND t.dead_at_ms>=?");
            arguments.add(epochMillis(from));
        }
        if (to != null) {
            sql.append(" AND t.dead_at_ms<?");
            arguments.add(epochMillis(to));
        }
        if (error != null) {
            sql.append(" AND t.error_message LIKE ? ESCAPE '!'");
            arguments.add("%" + error.replace("!", "!!").replace("%", "!%")
                    .replace("_", "!_") + "%");
        }
        if (position != null) {
            sql.append(" AND (t.dead_at_ms<? OR (t.dead_at_ms=? AND t.id<?))");
            arguments.add(position.deadAt);
            arguments.add(position.deadAt);
            arguments.add(position.id);
        }
        sql.append(" ORDER BY t.dead_at_ms DESC,t.id DESC LIMIT ?");
        arguments.add(limit + 1);
        List<TaskDetails> rows = jdbc.query(sql.toString(), (rs, index) -> details(rs), arguments.toArray());
        boolean more = rows.size() > limit;
        List<TaskDetails> items = more ? rows.subList(0, limit) : rows;
        String next = more ? encode(items.get(items.size() - 1).getTask()) : null;
        return new DeadTaskPage(items, next);
    }

    /** Finds one Task independently of the receiving Broker's current Bucket ownership. */
    public TaskDetails detail(String taskId) {
        nonblank(taskId, "taskId");
        return jdbc.query(DETAILS + " WHERE t.id=?", (rs, index) -> details(rs), taskId)
                .stream().findFirst().orElseThrow(() -> new NoSuchElementException("Task not found: " + taskId));
    }

    /** Lists immutable physical history without loading all Attempts for a long-lived Task. */
    public AttemptPage attempts(String taskId, int afterAttemptNo, int limit) {
        validateLimit(limit);
        nonblank(taskId, "taskId");
        if (afterAttemptNo < 0) {
            throw new IllegalArgumentException("afterAttemptNo must be nonnegative");
        }
        if (!Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM ast_tasks WHERE id=?)", Boolean.class, taskId))) {
            throw new NoSuchElementException("Task not found: " + taskId);
        }
        List<TaskAttempt> rows = jdbc.query("SELECT * FROM ast_task_attempts WHERE task_id=? AND attempt_no>? "
                        + "ORDER BY attempt_no LIMIT ?", (rs, index) -> attempt(rs), taskId, afterAttemptNo, limit + 1);
        boolean more = rows.size() > limit;
        List<TaskAttempt> items = more ? rows.subList(0, limit) : rows;
        Integer next = more ? items.get(items.size() - 1).getAttemptNo() : null;
        return new AttemptPage(items, next);
    }

    private static TaskDetails details(ResultSet rs) throws SQLException {
        String delayReason = rs.getString("delay_reason");
        String rejectionReason = rs.getString("rejection_reason");
        TaskData task = new TaskData(rs.getString("id"), rs.getString("job_id"), rs.getString("execution_id"),
                rs.getInt("current_attempt_no"), rs.getString("worker_id"), rs.getString("target_worker_id"),
                rs.getString("status"), rs.getString("result"), rs.getString("error_message"),
                rs.getString("error_stack_trace"), time(rs, "created_at_ms"), time(rs, "started_at_ms"),
                time(rs, "finished_at_ms"), rs.getInt("retry_count"), time(rs, "timeout_at_ms"),
                time(rs, "cancel_requested_at_ms"), time(rs, "updated_at_ms"), rs.getLong("version"),
                time(rs, "next_retry_at_ms"), time(rs, "dead_at_ms"), rs.getLong("last_fencing_token"),
                time(rs, "next_dispatch_at_ms"), delayReason == null ? null : DelayReason.valueOf(delayReason),
                rs.getLong("delay_count"), rejectionReason == null ? null : RejectionReason.valueOf(rejectionReason));
        ManualRetryData manual = rs.getString("manual_id") == null ? null : new ManualRetryData(
                rs.getString("manual_id"), task.getId(), time(rs, "requested_at_ms"),
                rs.getString("manual_broker_id"), rs.getString("previous_broker_id"), rs.getString("reason"),
                rs.getString("operator"), rs.getLong("source_version"), rs.getInt("previous_attempt_no"),
                time(rs, "previous_dead_at_ms"), rs.getString("previous_error_message"),
                time(rs, "previous_timeout_at_ms"), time(rs, "manual_timeout_at_ms"),
                rs.getObject("manual_attempt_no", Integer.class));
        return new TaskDetails(task, rs.getString("run_id"), rs.getString("trigger_id"), manual);
    }

    private static TaskAttempt attempt(ResultSet rs) throws SQLException {
        return new TaskAttempt(rs.getString("id"), rs.getString("task_id"), rs.getInt("attempt_no"),
                rs.getString("worker_id"), AttemptStatus.valueOf(rs.getString("status")),
                time(rs, "dispatched_at_ms"), time(rs, "started_at_ms"), time(rs, "finished_at_ms"),
                rs.getString("result"), rs.getString("error_code"), rs.getString("error_message"),
                rs.getString("error_stack_trace"), time(rs, "cancel_requested_at_ms"),
                time(rs, "created_at_ms"), time(rs, "updated_at_ms"), rs.getObject("fencing_token", Long.class),
                time(rs, "lease_expire_at_ms"), rs.getLong("lease_renew_seq"));
    }

    private static Instant time(ResultSet rs, String column) throws SQLException {
        Long value = rs.getObject(column, Long.class);
        return value == null ? null : Instant.ofEpochMilli(value);
    }

    private static void validateLimit(int limit) {
        if (limit < 1 || limit > 200) {
            throw new IllegalArgumentException("limit must be between 1 and 200");
        }
    }

    private static long epochMillis(Instant value) {
        try {
            return value.toEpochMilli();
        } catch (ArithmeticException failure) {
            throw new IllegalArgumentException("Time filter exceeds the supported millisecond range", failure);
        }
    }

    private static void nonblank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private static String encode(TaskData task) {
        String value = task.getDeadAt().toEpochMilli() + ":" + task.getId();
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static Cursor decode(String cursor) {
        try {
            if (cursor.isBlank() || cursor.length() > 160) {
                throw new IllegalArgumentException();
            }
            byte[] bytes = Base64.getUrlDecoder().decode(cursor);
            String value = new String(bytes, StandardCharsets.UTF_8);
            int separator = value.indexOf(':');
            long deadAt = Long.parseLong(value.substring(0, separator));
            String id = value.substring(separator + 1);
            if (!UUID.fromString(id).toString().equals(id)
                    || !Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(cursor)) {
                throw new IllegalArgumentException();
            }
            return new Cursor(deadAt, id);
        } catch (RuntimeException failure) {
            throw new IllegalArgumentException("Invalid DEAD Task cursor", failure);
        }
    }

    private static final class Cursor {
        private final long deadAt;
        private final String id;

        private Cursor(long deadAt, String id) {
            this.deadAt = deadAt;
            this.id = id;
        }
    }
}
