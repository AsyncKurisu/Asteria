package dev.asteria.storage;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Reads attempt history; package-local writes participate in the owning Task transaction. */
public final class TaskAttemptRepository {
    private final DataSource source;
    private final JdbcTemplate jdbc;

    public TaskAttemptRepository(DataSource source) {
        this.source = Objects.requireNonNull(source, "DataSource required");
        this.jdbc = new JdbcTemplate(source);
        this.jdbc.setQueryTimeout(5);
    }

    /** Finds a physical attempt without interpreting the Task retry budget. */
    public Optional<TaskAttempt> find(String taskId, int attemptNo) {
        List<TaskAttempt> rows = jdbc.query("SELECT * FROM ast_task_attempts WHERE task_id=? AND attempt_no=?",
                (rs, index) -> map(rs), taskId, attemptNo);
        return rows.stream().findFirst();
    }

    /** Returns recorded attempts in ascending sequence order; legacy Tasks can have no history. */
    public List<TaskAttempt> listByTask(String taskId) {
        return List.copyOf(jdbc.query("SELECT * FROM ast_task_attempts WHERE task_id=? ORDER BY attempt_no",
                (rs, index) -> map(rs), taskId));
    }

    TaskAttempt lockCurrent(TaskData task) {
        requireTransaction();
        return jdbc.query("SELECT * FROM ast_task_attempts WHERE task_id=? AND attempt_no=? FOR UPDATE",
                        (rs, index) -> map(rs), task.getId(), task.getCurrentAttemptNo())
                .stream().findFirst().orElse(null);
    }

    void insert(TaskAttempt attempt) {
        insert(attempt, null);
    }

    void insert(TaskAttempt attempt, Long bucketEpoch) {
        requireTransaction();
        if (attempt.getFencingToken() == null || attempt.getLeaseExpireAt() == null) {
            throw new IllegalArgumentException("New attempts require initial lease metadata");
        }
        jdbc.update("""
                INSERT INTO ast_task_attempts(id,task_id,attempt_no,worker_id,status,
                    dispatched_at_ms,created_at_ms,updated_at_ms,fencing_token,lease_expire_at_ms,authorizing_bucket_epoch)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
                """, attempt.getId(), attempt.getTaskId(), attempt.getAttemptNo(), attempt.getWorkerId(),
                attempt.getStatus().name(), attempt.getDispatchedTime().toEpochMilli(),
                attempt.getCreatedTime().toEpochMilli(), attempt.getUpdatedTime().toEpochMilli(),
                attempt.getFencingToken(), attempt.getLeaseExpireAt().toEpochMilli(), bucketEpoch);
    }

    void save(TaskAttempt previous, TaskAttempt next) {
        requireTransaction();
        if (previous.getStatus().isTerminal()) {
            throw new IllegalStateException("Confirmed attempt history is immutable");
        }
        if (!previous.getId().equals(next.getId()) || !previous.getTaskId().equals(next.getTaskId())
                || previous.getAttemptNo() != next.getAttemptNo()
                || !previous.getWorkerId().equals(next.getWorkerId())
                || !Objects.equals(previous.getFencingToken(), next.getFencingToken())
                || previous.getLeaseRenewSeq() != next.getLeaseRenewSeq()
                || !Objects.equals(previous.getLeaseExpireAt(), next.getLeaseExpireAt())) {
            throw new IllegalArgumentException("Attempt identity and Worker are immutable");
        }
        int changed = jdbc.update("""
                UPDATE ast_task_attempts SET status=?,started_at_ms=?,finished_at_ms=?,result=?,
                    error_code=?,error_message=?,error_stack_trace=?,cancel_requested_at_ms=?,updated_at_ms=?
                WHERE id=? AND task_id=? AND attempt_no=? AND status=? AND worker_id=? AND fencing_token <=> ?
                """, next.getStatus().name(), millis(next.getStartedTime()), millis(next.getFinishedTime()),
                next.getResult(), next.getErrorCode(), next.getErrorMessage(), next.getErrorStackTrace(),
                millis(next.getCancelRequestedAt()), next.getUpdatedTime().toEpochMilli(),
                previous.getId(), previous.getTaskId(), previous.getAttemptNo(), previous.getStatus().name(),
                previous.getWorkerId(), previous.getFencingToken());
        if (changed != 1) {
            throw new org.springframework.dao.OptimisticLockingFailureException("Attempt changed: " + previous.getId());
        }
    }

    /** Revokes the captured grant once; the parent Task CAS and aggregation share this transaction. */
    void expire(TaskAttempt previous, TaskAttempt next, Instant databaseNow) {
        requireTransaction();
        if (previous.getStatus().isTerminal() || next.getStatus() != AttemptStatus.LOST
                || !previous.getId().equals(next.getId())) {
            throw new IllegalArgumentException("Recovery requires the same unfinished Attempt");
        }
        int changed = jdbc.update("""
                UPDATE ast_task_attempts SET status='LOST',finished_at_ms=?,error_code=?,
                    error_message=?,updated_at_ms=?
                WHERE id=? AND task_id=? AND attempt_no=? AND worker_id=? AND status=?
                    AND fencing_token=? AND lease_expire_at_ms=? AND lease_renew_seq=?
                    AND lease_expire_at_ms<=?
                """, databaseNow.toEpochMilli(), next.getErrorCode(), next.getErrorMessage(), databaseNow.toEpochMilli(),
                previous.getId(), previous.getTaskId(), previous.getAttemptNo(), previous.getWorkerId(),
                previous.getStatus().name(), previous.getFencingToken(), previous.getLeaseExpireAt().toEpochMilli(),
                previous.getLeaseRenewSeq(), databaseNow.toEpochMilli());
        if (changed != 1) {
            throw new org.springframework.dao.OptimisticLockingFailureException("Recovery grant changed: " + previous.getId());
        }
    }

    private void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.hasResource(source)) {
            throw new IllegalStateException("Attempt writes require the owning Task transaction");
        }
    }

    /** Only the owning renewal transaction may mutate a live grant. */
    void renew(TaskAttempt previous, Instant expireAt, long renewSeq, Instant now) {
        requireTransaction();
        int changed = jdbc.update("""
                UPDATE ast_task_attempts SET lease_expire_at_ms=?,lease_renew_seq=?,updated_at_ms=?
                WHERE id=? AND task_id=? AND attempt_no=? AND worker_id=? AND status='RUNNING'
                    AND fencing_token=? AND lease_expire_at_ms=? AND lease_renew_seq=?
                    AND lease_expire_at_ms>? AND cancel_requested_at_ms IS NULL
                """, expireAt.toEpochMilli(), renewSeq, now.toEpochMilli(), previous.getId(),
                previous.getTaskId(), previous.getAttemptNo(), previous.getWorkerId(), previous.getFencingToken(),
                previous.getLeaseExpireAt().toEpochMilli(), previous.getLeaseRenewSeq(), now.toEpochMilli());
        if (changed != 1) {
            throw new org.springframework.dao.OptimisticLockingFailureException("Attempt grant changed: " + previous.getId());
        }
    }

    private static TaskAttempt map(ResultSet rs) throws SQLException {
        return new TaskAttempt(rs.getString("id"), rs.getString("task_id"), rs.getInt("attempt_no"),
                rs.getString("worker_id"), AttemptStatus.valueOf(rs.getString("status")),
                time(rs, "dispatched_at_ms"), time(rs, "started_at_ms"), time(rs, "finished_at_ms"),
                rs.getString("result"), rs.getString("error_code"), rs.getString("error_message"),
                rs.getString("error_stack_trace"), time(rs, "cancel_requested_at_ms"),
                time(rs, "created_at_ms"), time(rs, "updated_at_ms"), rs.getObject("fencing_token", Long.class),
                time(rs, "lease_expire_at_ms"), rs.getLong("lease_renew_seq"),
                rs.getObject("authorizing_bucket_epoch", Long.class));
    }

    private static Instant time(ResultSet rs, String column) throws SQLException {
        Long value = rs.getObject(column, Long.class);
        return value == null ? null : Instant.ofEpochMilli(value);
    }

    private static Long millis(Instant value) {
        return value == null ? null : value.toEpochMilli();
    }
}
