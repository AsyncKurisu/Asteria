package dev.asteria.broker.workflow;

import dev.asteria.common.json.Json;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.WorkflowData;

import java.time.Clock;
import java.util.Objects;

/** Workflow metadata, draft, and immutable publication commands. */
public final class WorkflowService {
    private final JdbcTaskStore store;
    private final Clock clock;

    public WorkflowService(JdbcTaskStore store, Clock clock) {
        this.store = Objects.requireNonNull(store);
        this.clock = Objects.requireNonNull(clock);
    }

    public WorkflowData create(String name, String description) {
        return store.getWorkflow(store.createWorkflow(name, description, clock.instant()));
    }

    public WorkflowData get(String id) {
        return store.getWorkflow(id);
    }

    public WorkflowData update(String id, String name, String description) {
        store.updateWorkflow(id, name, description, clock.instant());
        return get(id);
    }

    public WorkflowData saveDraft(String id, WorkflowConfiguration configuration) {
        store.saveWorkflowDraft(id, Json.write(Objects.requireNonNull(configuration)), clock.instant());
        return get(id);
    }

    public int publish(String id) {
        return store.publishWorkflow(id, draft -> Json.read(draft, WorkflowConfiguration.class).validate(),
                clock.instant());
    }
}
