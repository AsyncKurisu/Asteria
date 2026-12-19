package dev.asteria.storage;

/** Callback routing information without the full Job and Task collections. */
public final class TaskRoute {
    private final String id;
    private final int bucketId;
    private final BucketWriteScope scope;
    private final boolean multiTask;

    TaskRoute(String id, int bucketId, BucketWriteScope scope, boolean multiTask) {
        this.id = id;
        this.bucketId = bucketId;
        this.scope = scope;
        this.multiTask = multiTask;
    }

    public String getId() { return id; }
    public int getBucketId() { return bucketId; }
    public BucketWriteScope getScope() { return scope; }
    public boolean isMultiTask() { return multiTask; }
}
