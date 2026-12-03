package dev.asteria.storage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Deterministic balanced layout that retains the maximum possible current ownership. */
public final class RebalancePlanner {
    private RebalancePlanner() {
    }

    /**
     * Counts valid pending migrations at their target and never displaces a blocked Bucket.
     * If blocked ownership prevents quotas, returns the attainable layout without forcing a move.
     */
    public static Map<Integer, String> plan(Map<Integer, String> owners, List<String> eligibleMembers,
                                            Map<Integer, String> pendingTargets, Set<Integer> blockedBuckets) {
        TreeMap<Integer, String> effective = new TreeMap<>(owners);
        pendingTargets.forEach((bucket, target) -> {
            if (!effective.containsKey(bucket)) {
                throw new IllegalArgumentException("Pending migration references an unknown Bucket");
            }
            effective.put(bucket, target);
        });
        List<String> members = eligibleMembers.stream().distinct().sorted().toList();
        if (members.isEmpty()) {
            return Collections.unmodifiableMap(effective);
        }
        Map<String, Integer> counts = new HashMap<>();
        effective.values().forEach(owner -> counts.merge(owner, 1, Integer::sum));
        int floor = effective.size() / members.size();
        int remainder = effective.size() % members.size();
        List<String> recipients = new ArrayList<>(members);
        recipients.sort(Comparator.<String, Boolean>comparing(owner -> counts.getOrDefault(owner, 0) > floor)
                .reversed().thenComparing(Comparator.naturalOrder()));
        Map<String, Integer> quotas = new HashMap<>();
        members.forEach(owner -> quotas.put(owner, floor));
        for (int index = 0; index < remainder; index++) {
            quotas.merge(recipients.get(index), 1, Integer::sum);
        }
        Set<Integer> fixed = new HashSet<>(blockedBuckets);
        fixed.addAll(pendingTargets.keySet());
        Map<String, Integer> retained = new HashMap<>();
        Set<Integer> kept = new HashSet<>();
        for (var entry : effective.entrySet()) {
            if (fixed.contains(entry.getKey())) {
                kept.add(entry.getKey());
                retained.merge(entry.getValue(), 1, Integer::sum);
            }
        }
        for (var entry : effective.entrySet()) {
            String owner = entry.getValue();
            if (!kept.contains(entry.getKey()) && retained.getOrDefault(owner, 0) < quotas.getOrDefault(owner, 0)) {
                kept.add(entry.getKey());
                retained.merge(owner, 1, Integer::sum);
            }
        }
        for (var entry : effective.entrySet()) {
            if (kept.contains(entry.getKey())) {
                continue;
            }
            for (String target : members) {
                if (retained.getOrDefault(target, 0) < quotas.get(target)) {
                    entry.setValue(target);
                    retained.merge(target, 1, Integer::sum);
                    break;
                }
            }
        }
        return Collections.unmodifiableMap(effective);
    }
}
