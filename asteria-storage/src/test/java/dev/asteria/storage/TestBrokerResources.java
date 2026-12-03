package dev.asteria.storage;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.DoubleSupplier;
import javax.sql.DataSource;

/** Real database session and grants for integration-test fixtures. */
public final class TestBrokerResources implements AutoCloseable {
    private final DataSource source;
    private final BrokerSession session;
    private final JdbcBucketOwnershipRepository repository;
    private final Map<Integer, BucketWriteScope> scopes = new ConcurrentHashMap<>();
    private final BucketAuthorization authorization = new BucketAuthorization() {
        @Override
        public Optional<BucketWriteScope> currentScope(int bucketId) {
            return Optional.ofNullable(scopes.get(bucketId));
        }

        @Override
        public boolean isCurrent(BucketWriteScope scope) {
            return scope != null && scope.sameGrant(scopes.get(scope.getBucketId()));
        }
    };

    public TestBrokerResources(DataSource source, String brokerId, List<String> initialIds) {
        this.source = source;
        JdbcBucketStore store = new JdbcBucketStore(source);
        session = store.openSession(brokerId, brokerId);
        repository = new JdbcBucketOwnershipRepository(source, Duration.ofHours(1));
        try {
            store.initializeForSession(64, initialIds, session);
            for (BucketData bucket : repository.assignedTo(brokerId)) {
                BucketOwnershipResult result = repository.startupAcquire(bucket, session);
                if (!result.isApplied()) {
                    throw new IllegalStateException("Cannot acquire test Bucket " + bucket.getId() + ": " + result.getReason());
                }
                BucketData grant = result.getOwnership();
                BucketWriteScope scope = new BucketWriteScope(grant.getId(), brokerId, session.getInstanceId(), grant.getEpoch());
                scopes.put(grant.getId(), scope);
                if ("RECOVERING".equals(grant.getState()) && !repository.activate(scope, session).isApplied()) {
                    throw new IllegalStateException("Cannot activate test Bucket " + grant.getId());
                }
            }
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    public BrokerSession getSession() {
        return session;
    }
    public BucketAuthorization getAuthorization() {
        return authorization;
    }
    public BucketWriteGuard getGuard() {
        return new BucketWriteGuard(source, session, authorization);
    }
    public JdbcTaskStore newTaskStore() {
        return newTaskStore(Duration.ofSeconds(30));
    }
    public JdbcTaskStore newTaskStore(Duration duration) {
        return new JdbcTaskStore(source, session, authorization, duration);
    }

    public JdbcTaskStore newTaskStore(DoubleSupplier jitter) {
        return newTaskStore(jitter, Duration.ofSeconds(30));
    }

    public JdbcTaskStore newTaskStore(DoubleSupplier jitter, Duration duration) {
        return new JdbcTaskStore(source, session, authorization, jitter, duration);
    }

    public BucketWriteScope adoptTransferred(int bucketId) {
        BucketData bucket = repository.getOwnership(bucketId);
        BucketOwnershipResult renewed = repository.renew(bucketId, session, bucket.getEpoch());
        if (!renewed.isApplied()) {
            throw new IllegalStateException("Cannot adopt transferred Bucket " + bucketId + ": " + renewed.getReason());
        }
        BucketWriteScope scope = new BucketWriteScope(bucketId, session.getBrokerId(),
                session.getInstanceId(), bucket.getEpoch());
        scopes.put(bucketId, scope);
        return scope;
    }

    @Override
    public void close() {
        try {
            if (session.isValid()) {
                for (BucketWriteScope scope : scopes.values()) {
                    repository.release(scope.getBucketId(), session, scope.getEpoch());
                }
            }
        } finally {
            scopes.clear();
            session.close();
        }
    }
}
