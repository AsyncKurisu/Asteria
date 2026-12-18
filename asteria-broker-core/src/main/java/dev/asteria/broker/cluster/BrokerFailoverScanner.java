package dev.asteria.broker.cluster;

import dev.asteria.common.thread.ExecutorShutdown;
import dev.asteria.common.thread.NamedThreads;
import dev.asteria.storage.BrokerData;
import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.BucketOwnershipRepository;
import dev.asteria.storage.BucketOwnershipResult;
import dev.asteria.storage.ExpiredBucketBatch;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;

/** Claims expired foreign ownership in bounded waves, independently of grant renewal threads. */
public final class BrokerFailoverScanner implements AutoCloseable {
    interface Operations {
        boolean sessionValid();
        List<BrokerData> healthyMembers();
        ExpiredBucketBatch expiredBuckets(int afterBucketId, int limit);
        BucketOwnershipResult claim(BucketData expected);
        BucketOwnershipResult confirm(BucketData expected);
        void accept(BucketOwnershipResult result, long requestStartedNanos);
    }

    private final Operations operations;
    private final String brokerId;
    private final String instanceId;
    private final long intervalNanos;
    private final int batchSize;
    private final LongSupplier nanoTime;
    private final LongUnaryOperator jitter;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            new NamedThreads("bucket-failover-schedule"));
    private final ThreadPoolExecutor scans = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new SynchronousQueue<>(), new NamedThreads("bucket-failover-scan"));
    private final ThreadPoolExecutor claims;
    private final AtomicBoolean scanning = new AtomicBoolean();
    private final Set<Integer> inFlight = ConcurrentHashMap.newKeySet();
    private final Map<Integer, Observation> observations = new ConcurrentHashMap<>();
    private volatile BooleanSupplier permitted = () -> true;
    private volatile boolean closed;
    private boolean started;
    private int cursor = -1;
    private int confirmationCursor = -1;
    private int claimCursor = -1;

    public BrokerFailoverScanner(BucketOwnershipRepository repository, BrokerSession session,
                                 BucketLeaseManager manager, Duration interval, int batchSize,
                                 int maxConcurrentClaims) {
        this(new Operations() {
            public boolean sessionValid() {
                return session.isValid();
            }

            public List<BrokerData> healthyMembers() {
                return repository.healthyFailoverMembers();
            }

            public ExpiredBucketBatch expiredBuckets(int afterBucketId, int limit) {
                return repository.expiredBuckets(afterBucketId, limit);
            }

            public BucketOwnershipResult claim(BucketData expected) {
                return repository.tryFailover(expected, session);
            }

            public BucketOwnershipResult confirm(BucketData expected) {
                return repository.confirmFailover(expected, session);
            }

            public void accept(BucketOwnershipResult result, long requestStartedNanos) {
                manager.acceptFailover(result, requestStartedNanos);
            }
        }, session.getBrokerId(), session.getInstanceId(), interval, batchSize, maxConcurrentClaims,
                System::nanoTime, bound -> ThreadLocalRandom.current().nextLong(bound));
    }

    BrokerFailoverScanner(Operations operations, String brokerId, String instanceId, Duration interval,
                          int batchSize, int maxConcurrentClaims, LongSupplier nanoTime,
                          LongUnaryOperator jitter) {
        this.operations = Objects.requireNonNull(operations, "operations");
        this.brokerId = Objects.requireNonNull(brokerId, "brokerId");
        this.instanceId = Objects.requireNonNull(instanceId, "instanceId");
        this.intervalNanos = interval.toNanos();
        if (intervalNanos <= 0 || batchSize < 1 || maxConcurrentClaims < 1) {
            throw new IllegalArgumentException("Positive failover interval, batch and concurrency required");
        }
        this.batchSize = batchSize;
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.jitter = Objects.requireNonNull(jitter, "jitter");
        // Keep one bounded wave while claim lanes are busy. Each queued candidate still
        // rechecks readiness and performs the same transactional owner/epoch CAS on dequeue.
        this.claims = new ThreadPoolExecutor(maxConcurrentClaims, maxConcurrentClaims, 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(batchSize), new NamedThreads("bucket-failover-claim"));
    }

    /** Adds the application/runtime readiness gate, checked before every scan and claim. */
    public void permitWhile(BooleanSupplier permitted) {
        this.permitted = Objects.requireNonNull(permitted, "permitted");
    }

    /** Starts bounded background waves. Database reads never run on the scheduling thread. */
    public synchronized void start() {
        if (closed || started) {
            throw new IllegalStateException("Failover scanner cannot be started");
        }
        started = true;
        scheduler.scheduleWithFixedDelay(this::scheduleScan, 0, intervalNanos, TimeUnit.NANOSECONDS);
    }

    private boolean mayRun() {
        return !closed && permitted.getAsBoolean() && operations.sessionValid();
    }

    private void scheduleScan() {
        if (closed || !scanning.compareAndSet(false, true)) {
            return;
        }
        try {
            scans.execute(() -> {
                try {
                    scanOnce();
                } finally {
                    scanning.set(false);
                }
            });
        } catch (RejectedExecutionException stopped) {
            scanning.set(false);
        }
    }

    void scanOnce() {
        try {
            if (!mayRun()) {
                return;
            }
            List<BrokerData> members = operations.healthyMembers();
            ExpiredBucketBatch batch = operations.expiredBuckets(cursor, batchSize);
            List<BucketData> buckets = batch.getBuckets();
            cursor = buckets.isEmpty() ? -1 : buckets.get(buckets.size() - 1).getId();
            Set<Integer> wave = new HashSet<>();
            int submitted = reconcilePending(wave);
            int start = 0;
            while (start < buckets.size() && buckets.get(start).getId() <= claimCursor) {
                start++;
            }
            for (int offset = 0; offset < buckets.size(); offset++) {
                BucketData expected = buckets.get((start + offset) % buckets.size());
                if (submitted >= batchSize) {
                    break;
                }
                if (!wave.add(expected.getId()) || inFlight.contains(expected.getId())) {
                    continue;
                }
                Observation observation = observations.compute(expected.getId(), (id, previous) ->
                        previous != null && (previous.needsConfirmation || sameExpected(previous.expected, expected)) ? previous
                                : new Observation(expected, sampleJitter()));
                if (!observation.needsConfirmation && !due(expected, members, batch.getDatabaseTime(), observation)) {
                    continue;
                }
                if (submit(observation)) {
                    submitted++;
                    claimCursor = expected.getId();
                }
            }
        } catch (RuntimeException failure) {
            log("Failover scan failed; waiting for next bounded wave", failure);
        }
    }

    private int reconcilePending(Set<Integer> wave) {
        List<Observation> pending = observations.values().stream()
                .filter(observation -> observation.needsConfirmation)
                .sorted(java.util.Comparator.comparingInt(observation -> observation.expected.getId()))
                .toList();
        int submitted = 0;
        int start = 0;
        while (start < pending.size() && pending.get(start).expected.getId() <= confirmationCursor) {
            start++;
        }
        for (int offset = 0; offset < pending.size() && submitted < batchSize; offset++) {
            Observation observation = pending.get((start + offset) % pending.size());
            int id = observation.expected.getId();
            wave.add(id);
            if (submit(observation)) {
                submitted++;
                confirmationCursor = id;
            }
        }
        return submitted;
    }

    private boolean submit(Observation observation) {
        int id = observation.expected.getId();
        if ((observation.attempted && nanoTime.getAsLong() - observation.nextAttempt < 0)
                || !inFlight.add(id)) {
            return false;
        }
        try {
            claims.execute(() -> claim(observation));
            return true;
        } catch (RejectedExecutionException busy) {
            inFlight.remove(id);
            return false;
        }
    }

    private long sampleJitter() {
        long maximum = intervalNanos / 4;
        long sampled = jitter.applyAsLong(maximum + 1);
        if (sampled < 0 || sampled > maximum) {
            throw new IllegalArgumentException("Failover jitter exceeds interval / 4");
        }
        return sampled;
    }

    private boolean due(BucketData expected, List<BrokerData> members, Instant databaseTime,
                        Observation observation) {
        if (databaseTime.isBefore(expected.getLeaseExpireAt())) {
            return false;
        }
        List<BrokerData> candidates = rankedCandidates(expected.getId(), members, expected.getOwnerBrokerId());
        for (int rank = 0; rank < candidates.size(); rank++) {
            BrokerData candidate = candidates.get(rank);
            if (brokerId.equals(candidate.getId()) && instanceId.equals(candidate.getInstanceId())) {
                Duration elapsed = Duration.between(expected.getLeaseExpireAt(), databaseTime);
                Duration delay = Duration.ofNanos(intervalNanos).multipliedBy(rank).plusNanos(observation.jitterNanos);
                return elapsed.compareTo(delay) >= 0;
            }
        }
        return false;
    }

    private void claim(Observation observation) {
        int id = observation.expected.getId();
        try {
            if (!mayRun()) {
                return;
            }
            long begin = nanoTime.getAsLong();
            BucketOwnershipResult result;
            if (observation.needsConfirmation) {
                result = operations.confirm(observation.expected);
                observation.needsConfirmation = false;
            } else {
                try {
                    result = operations.claim(observation.expected);
                } catch (RuntimeException uncertain) {
                    if (!mayRun()) {
                        return;
                    }
                    observation.needsConfirmation = true;
                    begin = nanoTime.getAsLong();
                    result = operations.confirm(observation.expected);
                    observation.needsConfirmation = false;
                }
            }
            if (result.isApplied() && mayRun()) {
                operations.accept(result, begin);
            }
        } catch (RuntimeException failure) {
            log("Bucket " + id + " failover unresolved; waiting for next bounded wave", failure);
        } finally {
            observation.nextAttempt = nanoTime.getAsLong() + intervalNanos;
            observation.attempted = true;
            inFlight.remove(id);
        }
    }

    /** Stable rendezvous ranking: unsigned SHA-256 descending, then stable Broker ID. */
    static List<BrokerData> rankedCandidates(int bucketId, List<BrokerData> members, String previousOwner) {
        List<BrokerData> candidates = new ArrayList<>();
        for (BrokerData member : members) {
            if (member.isFailoverReady() && "ONLINE".equals(member.getStatus())
                    && member.getInstanceId() != null && !previousOwner.equals(member.getId())) {
                candidates.add(member);
            }
        }
        candidates.sort((left, right) -> {
            int score = Arrays.compareUnsigned(score(bucketId, right.getId()), score(bucketId, left.getId()));
            return score == 0 ? left.getId().compareTo(right.getId()) : score;
        });
        return candidates;
    }

    private static byte[] score(int bucketId, String brokerId) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bucketId).array());
            return digest.digest(brokerId.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private static boolean sameExpected(BucketData left, BucketData right) {
        return left.getId() == right.getId() && left.getEpoch() == right.getEpoch()
                && left.getOwnerBrokerId().equals(right.getOwnerBrokerId())
                && Objects.equals(left.getOwnerInstanceId(), right.getOwnerInstanceId())
                && left.getLeaseExpireAt().equals(right.getLeaseExpireAt())
                && left.getState().equals(right.getState())
                && Objects.equals(left.getTransferId(), right.getTransferId());
    }

    @Override
    public synchronized void close() {
        closed = true;
        scheduler.shutdownNow();
        scans.shutdownNow();
        claims.shutdownNow();
        ExecutorShutdown.awaitTermination(scheduler, Duration.ofSeconds(5));
        ExecutorShutdown.awaitTermination(scans, Duration.ofSeconds(5));
        ExecutorShutdown.awaitTermination(claims, Duration.ofSeconds(5));
        observations.clear();
        inFlight.clear();
    }

    private static void log(String message, Throwable failure) {
        System.getLogger(BrokerFailoverScanner.class.getName()).log(System.Logger.Level.WARNING, message, failure);
    }

    private static final class Observation {
        private final BucketData expected;
        private final long jitterNanos;
        private volatile long nextAttempt;
        private volatile boolean attempted;
        private volatile boolean needsConfirmation;

        private Observation(BucketData expected, long jitterNanos) {
            this.expected = expected;
            this.jitterNanos = jitterNanos;
        }
    }
}
