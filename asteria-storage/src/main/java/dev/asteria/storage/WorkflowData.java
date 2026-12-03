package dev.asteria.storage;

import java.time.Instant;

/** Immutable Workflow metadata and publication snapshot. */
public final class WorkflowData {
    private final String id;
    private final String name;
    private final String description;
    private final String draft;
    private final Integer publishedRevision;
    private final String configuration;
    private final Instant createdTime;
    private final Instant updatedTime;

    public WorkflowData(String id, String name, String description, String draft, Integer publishedRevision,
                        String configuration, Instant createdTime, Instant updatedTime) {
        this.id = id;
        this.name = name;
        this.description = description;
        this.draft = draft;
        this.publishedRevision = publishedRevision;
        this.configuration = configuration;
        this.createdTime = createdTime;
        this.updatedTime = updatedTime;
    }

    public String getId() { return id; }
    public String getName() { return name; }
    public String getDescription() { return description; }
    public String getDraft() { return draft; }
    public Integer getPublishedRevision() { return publishedRevision; }
    public String getConfiguration() { return configuration; }
    public Instant getCreatedTime() { return createdTime; }
    public Instant getUpdatedTime() { return updatedTime; }
}
