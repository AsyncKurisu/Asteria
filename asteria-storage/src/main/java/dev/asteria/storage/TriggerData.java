package dev.asteria.storage;

import java.time.Instant;

/** Immutable query snapshot of persisted trigger data. */
public final class TriggerData {
    private final String id;
    private final String name;
    private final String draft;
    private final Integer publishedRevision;
    private final boolean enabled;
    private final Instant createdTime;
    private final Instant updatedTime;

    public TriggerData(String id,
            String name,
            String draft,
            Integer publishedRevision,
            boolean enabled,
            Instant createdTime,
            Instant updatedTime) {
        this.id = id;
        this.name = name;
        this.draft = draft;
        this.publishedRevision = publishedRevision;
        this.enabled = enabled;
        this.createdTime = createdTime;
        this.updatedTime = updatedTime;
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getDraft() {
        return draft;
    }

    public Integer getPublishedRevision() {
        return publishedRevision;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public Instant getCreatedTime() {
        return createdTime;
    }

    public Instant getUpdatedTime() {
        return updatedTime;
    }
}
