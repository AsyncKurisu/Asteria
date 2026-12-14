package dev.asteria.broker.worker.selection;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/** Worker selection settings persisted with an executor configuration. */
public final class DispatchOptions {
    public static final String RANDOM = "RANDOM";
    public static final String ROUND_ROBIN = "ROUND_ROBIN";
    public static final String CONSISTENT_HASH = "CONSISTENT_HASH";
    public static final String APPOINT = "APPOINT";
    public static final String ADAPTIVE = "ADAPTIVE";

    private final String loadBalanceType;
    private final String hashKey;
    private final String workerId;
    private final List<TagFilter> tagFilters;

    /** Creates dispatch options while retaining unknown values for editable drafts. */
    @JsonCreator
    public DispatchOptions(@JsonProperty("loadBalanceType") String loadBalanceType,
                           @JsonProperty("hashKey") String hashKey,
                           @JsonProperty("workerId") String workerId,
                           @JsonProperty("tagFilters") List<TagFilter> tagFilters) {
        this.loadBalanceType = loadBalanceType == null ? RANDOM : loadBalanceType;
        this.hashKey = hashKey;
        this.workerId = workerId;
        this.tagFilters = tagFilters == null
                ? List.of()
                : Collections.unmodifiableList(new ArrayList<>(tagFilters));
    }

    /** Returns default random dispatch options. */
    public static DispatchOptions random() {
        return new DispatchOptions(RANDOM, null, null, null);
    }

    /** Checks strategy-specific fields and all configured tag filters. */
    public void validate() {
        if (!RANDOM.equals(loadBalanceType)
                && !ROUND_ROBIN.equals(loadBalanceType)
                && !CONSISTENT_HASH.equals(loadBalanceType)
                && !APPOINT.equals(loadBalanceType)
                && !ADAPTIVE.equals(loadBalanceType)) {
            throw new IllegalArgumentException("Unknown load balance type: " + loadBalanceType);
        }
        if (CONSISTENT_HASH.equals(loadBalanceType) && isBlank(hashKey)) {
            throw new IllegalArgumentException("CONSISTENT_HASH requires a nonblank hashKey");
        }
        if (APPOINT.equals(loadBalanceType) && isBlank(workerId)) {
            throw new IllegalArgumentException("APPOINT requires a nonblank workerId");
        }
        for (TagFilter tagFilter : tagFilters) {
            if (tagFilter == null) {
                throw new IllegalArgumentException("Tag filters must not contain null entries");
            }
            tagFilter.validate();
        }
    }

    /** Prepares an AND predicate with each configured regular expression compiled once. */
    public Predicate<Map<String, Set<String>>> prepareTagPredicates() {
        List<Predicate<Map<String, Set<String>>>> predicates = new ArrayList<>(tagFilters.size());
        for (TagFilter tagFilter : tagFilters) {
            predicates.add(tagFilter.prepare());
        }
        return workerTags -> predicates.stream().allMatch(predicate -> predicate.test(workerTags));
    }

    public String getLoadBalanceType() {
        return loadBalanceType;
    }

    public String getHashKey() {
        return hashKey;
    }

    public String getWorkerId() {
        return workerId;
    }

    public List<TagFilter> getTagFilters() {
        return tagFilters;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
