package dev.asteria.server;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import dev.asteria.broker.task.TaskService;
import dev.asteria.storage.AttemptPage;
import dev.asteria.storage.DeadTaskPage;
import dev.asteria.storage.JdbcTaskQueryStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.TaskDetails;
import dev.asteria.storage.TaskEvent;
import dev.asteria.storage.TaskTransitionResult;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** DEAD Task administration; all state changes enter the existing lifecycle transaction. */
@RestController
@RequestMapping("/api/v1/tasks")
public final class TaskController {
    private final JdbcTaskQueryStore queries;
    private final JdbcTaskStore store;
    private final TaskService tasks;
    private final Clock clock;
    private final dev.asteria.storage.BucketWriteGuard guard;

    public TaskController(JdbcTaskQueryStore queries, JdbcTaskStore store, TaskService tasks, Clock clock,
                          dev.asteria.storage.BrokerSession session,
                          dev.asteria.broker.cluster.BucketLeaseManager manager, javax.sql.DataSource source) {
        this.queries = queries;
        this.store = store;
        this.tasks = tasks;
        this.clock = clock;
        this.guard = new dev.asteria.storage.BucketWriteGuard(source, session, manager);
    }

    @GetMapping("/dead")
    public DeadTaskPage dead(@RequestParam(value = "triggerId", required = false) String triggerId,
                             @RequestParam(value = "from", required = false)
                             @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                             @RequestParam(value = "to", required = false)
                             @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
                             @RequestParam(value = "error", required = false) String error,
                             @RequestParam(value = "cursor", required = false) String cursor,
                             @RequestParam(value = "limit", defaultValue = "50") int limit) {
        return queries.dead(triggerId, from, to, error, cursor, limit);
    }

    @GetMapping("/{id}")
    public TaskDetails detail(@PathVariable("id") String id) {
        return queries.detail(id);
    }

    @GetMapping("/{id}/attempts")
    public AttemptPage attempts(@PathVariable("id") String id,
                                @RequestParam(value = "afterAttemptNo", defaultValue = "0") int afterAttemptNo,
                                @RequestParam(value = "limit", defaultValue = "50") int limit) {
        return queries.attempts(id, afterAttemptNo, limit);
    }

    @PostMapping("/{id}/manual-retry")
    public ResponseEntity<TaskDetails> manualRetry(@PathVariable("id") String id,
                                                   @RequestBody ManualRetryRequest request) {
        TaskDetails snapshot = queries.detail(id);
        var scope = store.admissionScope(store.runForTask(id).getBucketId());
        TaskTransitionResult result = store.applyTaskEvent(TaskEvent.manualRetry(snapshot.getTask(),
                request.getExpectedVersion(), clock.instant(), request.getReason(), request.getOperator()).withScope(scope));
        if (!result.isApplied()) {
            if ("BROKER_FENCED".equals(result.getRejectionCode())) {
                throw guard.ownershipException(scope.getBucketId());
            }
            throw new IllegalStateException(result.getMessage());
        }
        tasks.dispatch(store.runForTask(id));
        return ResponseEntity.accepted().location(URI.create("/api/v1/tasks/" + id)).body(queries.detail(id));
    }

    /** Operator is optional, unverified caller metadata. expectedVersion guards duplicate acceptance. */
    public static final class ManualRetryRequest {
        private final long expectedVersion;
        private final String reason;
        private final String operator;

        @JsonCreator
        public ManualRetryRequest(@JsonProperty("expectedVersion") Long expectedVersion,
                                   @JsonProperty("reason") String reason,
                                   @JsonProperty("operator") String operator) {
            if (expectedVersion == null || expectedVersion < 0) {
                throw new IllegalArgumentException("expectedVersion must be provided and nonnegative");
            }
            if (reason == null || reason.isBlank() || reason.length() > 1024) {
                throw new IllegalArgumentException("reason must contain 1 to 1024 nonblank characters");
            }
            if (operator != null && (operator.isBlank() || operator.length() > 128)) {
                throw new IllegalArgumentException("operator must contain 1 to 128 nonblank characters when present");
            }
            this.expectedVersion = expectedVersion;
            this.reason = reason;
            this.operator = operator;
        }

        public long getExpectedVersion() {
            return expectedVersion;
        }

        public String getReason() {
            return reason;
        }

        public String getOperator() {
            return operator;
        }
    }
}
