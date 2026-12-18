package dev.asteria.server;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.trigger.TriggerService;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TriggerData;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.Map;

/** M4 management endpoints: publication, manual execution and persisted hierarchy queries. */
@RestController
@RequestMapping("/api/v1")
public final class TriggerController {
    private final TriggerService triggers;
    private final JdbcTaskStore store;
    private final dev.asteria.storage.JdbcBucketStore buckets;
    private final dev.asteria.storage.BucketWriteGuard guard;

    public TriggerController(TriggerService triggers, JdbcTaskStore store,
                             dev.asteria.storage.JdbcBucketStore buckets,
                             dev.asteria.storage.BrokerSession session,
                             dev.asteria.broker.cluster.BucketLeaseManager manager, javax.sql.DataSource source) {
        this.triggers = triggers;
        this.store = store;
        this.buckets = buckets;
        this.guard = new dev.asteria.storage.BucketWriteGuard(source, session, manager);
    }

    @PostMapping("/triggers")
    public ResponseEntity<TriggerData> create(@RequestBody CreateTrigger request) {
        TriggerData trigger = triggers.create(request.getName());
        return ResponseEntity.created(URI.create("/api/v1/triggers/" + trigger.getId())).body(trigger);
    }

    @GetMapping("/triggers/{id}")
    public TriggerData get(@PathVariable("id") String id) {
        return triggers.get(id);
    }

    @PutMapping("/triggers/{id}/draft")
    public TriggerData draft(@PathVariable("id") String id, @RequestBody ExecutorConfiguration configuration) {
        triggers.saveDraft(id, configuration);
        return triggers.get(id);
    }

    @PostMapping("/triggers/{id}/publish")
    public Map<String, Integer> publish(@PathVariable("id") String id) {
        try {
            return Map.of("revision", triggers.publish(id));
        } catch (dev.asteria.storage.BrokerFencedException fenced) {
            throw guard.ownershipException(buckets.bucketFor(id));
        }
    }

    @PostMapping("/triggers/{id}/enable")
    public TriggerData enable(@PathVariable("id") String id) {
        try {
            triggers.setEnabled(id, true);
        } catch (dev.asteria.storage.BrokerFencedException fenced) {
            throw guard.ownershipException(buckets.bucketFor(id));
        }
        return triggers.get(id);
    }

    @PostMapping("/triggers/{id}/disable")
    public TriggerData disable(@PathVariable("id") String id) {
        try {
            triggers.setEnabled(id, false);
        } catch (dev.asteria.storage.BrokerFencedException fenced) {
            throw guard.ownershipException(buckets.bucketFor(id));
        }
        return triggers.get(id);
    }

    @PostMapping("/triggers/{id}/fire")
    public ResponseEntity<RunData> fire(@PathVariable("id") String id,
                                        @RequestHeader(value = "Idempotency-Key", required = false) String key,
                                        jakarta.servlet.http.HttpServletRequest request) {
        if (key != null && (request.getContentLengthLong() > 0 || request.getHeader("Transfer-Encoding") != null
                || request.getQueryString() != null)) {
            throw new IllegalArgumentException("Keyed fire accepts only the trigger path and no payload");
        }
        try {
            RunData run = triggers.fire(id, key);
            return ResponseEntity.accepted().location(URI.create("/api/v1/runs/" + run.getId())).body(run);
        } catch (dev.asteria.storage.BrokerFencedException fenced) {
            throw guard.ownershipException(buckets.bucketFor(id));
        }
    }

    @GetMapping("/manual-requests")
    public RunData accepted(@RequestHeader("Idempotency-Key") String key) {
        RunData run = store.acceptedRun(key);
        if (run == null) {
            throw new java.util.NoSuchElementException("No committed Run visible for this key");
        }
        return run;
    }

    @GetMapping("/runs/{id}")
    public RunData run(@PathVariable("id") String id) {
        return store.getRun(id);
    }

    public static final class CreateTrigger {
        private final String name;

        @JsonCreator
        public CreateTrigger(@JsonProperty("name") String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }
    }
}
