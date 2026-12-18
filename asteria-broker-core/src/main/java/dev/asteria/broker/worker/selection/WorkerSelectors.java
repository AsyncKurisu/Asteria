package dev.asteria.broker.worker.selection;

import dev.asteria.broker.worker.WorkerRegistry.RegisteredWorker;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.IntUnaryOperator;
import java.util.function.LongSupplier;

/** Stateful broker-local implementations of the supported Worker dispatch strategies. */
public final class WorkerSelectors {
    private static final int DIGEST_REPLICAS = 16;

    private final IntUnaryOperator randomIndex;
    private final AdaptiveWorkerSelector adaptive;
    private final LongSupplier monotonicTime;
    private final ConcurrentMap<ScopeKey, RoundRobinState> roundRobinStates = new ConcurrentHashMap<>();
    private final ConcurrentMap<ScopeKey, HashRing> hashRings = new ConcurrentHashMap<>();

    /** Creates selectors using uniformly distributed random candidate indexes. */
    public WorkerSelectors() {
        this(bound -> ThreadLocalRandom.current().nextInt(bound));
    }

    WorkerSelectors(IntUnaryOperator randomIndex) {
        this(randomIndex, AdaptiveSettings.defaults(), System::nanoTime);
    }

    WorkerSelectors(AdaptiveSettings settings, LongSupplier monotonicTime) {
        this(bound -> ThreadLocalRandom.current().nextInt(bound), settings, monotonicTime);
    }

    WorkerSelectors(IntUnaryOperator randomIndex, AdaptiveSettings settings, LongSupplier monotonicTime) {
        this.randomIndex = Objects.requireNonNull(randomIndex, "randomIndex");
        this.monotonicTime = Objects.requireNonNull(monotonicTime, "monotonicTime");
        adaptive = new AdaptiveWorkerSelector(settings, randomIndex);
    }

    /** Selects at most one candidate using the configured dispatch strategy. */
    public Optional<RegisteredWorker> select(String applicationName,
                                             String executorName,
                                             DispatchOptions options,
                                             List<RegisteredWorker> candidates) {
        Objects.requireNonNull(options, "options");
        if (candidates == null || candidates.isEmpty()) {
            return Optional.empty();
        }
        List<RegisteredWorker> sorted = candidates.stream()
                .filter(Objects::nonNull)
                .sorted(Comparator.comparing(worker -> worker.getRegistration().getWorkerId()))
                .toList();
        if (sorted.isEmpty()) {
            return Optional.empty();
        }

        return switch (options.getLoadBalanceType()) {
            case DispatchOptions.RANDOM -> selectRandom(sorted);
            case DispatchOptions.APPOINT -> selectAppointed(options, sorted);
            case DispatchOptions.ROUND_ROBIN -> selectRoundRobin(applicationName, executorName, sorted);
            case DispatchOptions.CONSISTENT_HASH -> selectConsistentHash(applicationName, executorName,
                    options.getHashKey(), sorted);
            case DispatchOptions.ADAPTIVE -> {
                long now = monotonicTime.getAsLong();
                if (adaptive.allExpired(sorted, now)) {
                    var eligible = sorted.stream().filter(RegisteredWorker::isOnline)
                            .filter(WorkerFilter::hasCapacity).toList();
                    yield eligible.isEmpty() ? Optional.empty()
                            : selectRoundRobin(applicationName, executorName, eligible);
                }
                yield adaptive.select(sorted, now);
            }
            default -> Optional.empty();
        };
    }

    private Optional<RegisteredWorker> selectRandom(List<RegisteredWorker> candidates) {
        int index = randomIndex.applyAsInt(candidates.size());
        if (index < 0 || index >= candidates.size()) {
            throw new IllegalStateException("Random index must be within the candidate list");
        }
        return Optional.of(candidates.get(index));
    }

    private Optional<RegisteredWorker> selectAppointed(DispatchOptions options,
                                                        List<RegisteredWorker> candidates) {
        return candidates.stream()
                .filter(worker -> worker.getRegistration().getWorkerId().equals(options.getWorkerId()))
                .findFirst();
    }

    private Optional<RegisteredWorker> selectRoundRobin(String applicationName,
                                                        String executorName,
                                                        List<RegisteredWorker> candidates) {
        ScopeKey scope = new ScopeKey(applicationName, executorName);
        RoundRobinState state = roundRobinStates.computeIfAbsent(scope, ignored -> new RoundRobinState());
        synchronized (state) {
            Map<String, Integer> credits = state.credits;
            List<String> ids = candidates.stream()
                    .map(worker -> worker.getRegistration().getWorkerId())
                    .distinct()
                    .toList();
            credits.keySet().retainAll(ids);

            String selectedId = null;
            int highestCredit = Integer.MIN_VALUE;
            for (String id : ids) {
                int credit = credits.getOrDefault(id, 0) + 1;
                credits.put(id, credit);
                if (credit > highestCredit) {
                    highestCredit = credit;
                    selectedId = id;
                }
            }

            int totalWeight = ids.size();
            credits.put(selectedId, credits.get(selectedId) - totalWeight);
            String winnerId = selectedId;
            return candidates.stream()
                    .filter(worker -> worker.getRegistration().getWorkerId().equals(winnerId))
                    .findFirst();
        }
    }

    private Optional<RegisteredWorker> selectConsistentHash(String applicationName,
                                                            String executorName,
                                                            String hashKey,
                                                            List<RegisteredWorker> candidates) {
        if (hashKey == null || hashKey.isBlank()) {
            return Optional.empty();
        }
        ScopeKey scope = new ScopeKey(applicationName, executorName);
        List<String> ids = candidates.stream()
                .map(worker -> worker.getRegistration().getWorkerId())
                .distinct()
                .toList();
        String selectedId;
        HashRing ring = hashRings.compute(scope, (ignored, cached) -> cached != null && cached.workerIds.equals(ids)
                ? cached
                : HashRing.create(ids));
        selectedId = ring.select(hashKey);
        String winnerId = selectedId;
        return candidates.stream()
                .filter(worker -> worker.getRegistration().getWorkerId().equals(winnerId))
                .findFirst();
    }

    private static final class HashRing {
        private final List<String> workerIds;
        private final TreeMap<Long, String> points;

        private HashRing(List<String> workerIds, TreeMap<Long, String> points) {
            this.workerIds = workerIds;
            this.points = points;
        }

        private static HashRing create(List<String> workerIds) {
            TreeMap<Long, String> points = new TreeMap<>();
            for (String workerId : workerIds) {
                for (int replica = 0; replica < DIGEST_REPLICAS; replica++) {
                    byte[] digest = md5(workerId + replica);
                    for (int offset = 0; offset < digest.length; offset += Integer.BYTES) {
                        points.putIfAbsent(unsignedLittleEndianInt(digest, offset), workerId);
                    }
                }
            }
            return new HashRing(List.copyOf(workerIds), points);
        }

        private String select(String key) {
            long point = unsignedLittleEndianInt(md5(key), 0);
            Map.Entry<Long, String> entry = points.ceilingEntry(point);
            return entry == null ? points.firstEntry().getValue() : entry.getValue();
        }

        private static byte[] md5(String value) {
            try {
                return MessageDigest.getInstance("MD5").digest(value.getBytes(StandardCharsets.UTF_8));
            } catch (NoSuchAlgorithmException exception) {
                throw new IllegalStateException("MD5 is required by the consistent hash dispatch contract", exception);
            }
        }

        private static long unsignedLittleEndianInt(byte[] bytes, int offset) {
            return (bytes[offset] & 0xffL)
                    | ((bytes[offset + 1] & 0xffL) << 8)
                    | ((bytes[offset + 2] & 0xffL) << 16)
                    | ((bytes[offset + 3] & 0xffL) << 24);
        }
    }

    private static final class RoundRobinState {
        private final Map<String, Integer> credits = new HashMap<>();
    }

    private static final class ScopeKey {
        private final String applicationName;
        private final String executorName;

        private ScopeKey(String applicationName, String executorName) {
            this.applicationName = applicationName;
            this.executorName = executorName;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof ScopeKey that)) {
                return false;
            }
            return Objects.equals(applicationName, that.applicationName)
                    && Objects.equals(executorName, that.executorName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(applicationName, executorName);
        }
    }
}
