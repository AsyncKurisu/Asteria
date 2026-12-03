package dev.asteria.broker.cluster;

import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.BucketData;
import dev.asteria.storage.BucketOwnershipResult;
import dev.asteria.storage.BucketWriteScope;
import dev.asteria.storage.JdbcBucketOwnershipRepository;
import dev.asteria.storage.JdbcBucketStore;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Uses a real commit and loses only its acknowledgement to the Broker. */
class BrokerLeaseControlIT {
    @Test
    void lostCommitAcknowledgementIsolatesUntilSameGrantIsConfirmedAndExpiryFences() throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        assertNotNull(url, "Real MySQL URL is required");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        String schema = "p4m2_commit_" + UUID.randomUUID().toString().replace("-", "");
        admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try {
            int query = url.indexOf('?');
            String base = query < 0 ? url : url.substring(0, query);
            String suffix = query < 0 ? "" : url.substring(query);
            DataSource delegate = new DriverManagerDataSource(base.substring(0, base.lastIndexOf('/') + 1)
                    + schema + suffix, user, password);
            AtomicBoolean loseNextCommit = new AtomicBoolean();
            DataSource source = new CommitAckDataSource(delegate, loseNextCommit);
            Flyway.configure().dataSource(source).load().migrate();
            JdbcTemplate jdbc = new JdbcTemplate(source);
            JdbcBucketStore buckets = new JdbcBucketStore(source);
            buckets.initialize(64, List.of("broker"));
            try (BrokerSession session = buckets.openSession("broker", "broker")) {
                JdbcBucketOwnershipRepository repository = new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(30));
                BucketData initial = repository.bindInitialOwnership(repository.getOwnership(0), session).getOwnership();
                BucketWriteScope scope = new BucketWriteScope(0, "broker", session.getInstanceId(), initial.getEpoch());
                assertTrue(repository.activate(scope, session).isApplied());
                AtomicInteger acquisitions = new AtomicInteger();
                BucketLeaseManager.Operations operations = new BucketLeaseManager.Operations() {
                    public List<BucketData> assignedBuckets() { return List.of(repository.getOwnership(0)); }
                    public boolean sessionValid() { return session.isValid(); }
                    public BucketOwnershipResult acquire(BucketData bucket) {
                        acquisitions.incrementAndGet();
                        return repository.renew(bucket.getId(), session, bucket.getEpoch());
                    }
                    public BucketOwnershipResult renew(BucketWriteScope captured) {
                        return repository.renew(captured.getBucketId(), session, captured.getEpoch());
                    }
                    public BucketOwnershipResult activate(BucketWriteScope captured) {
                        return repository.activate(captured, session);
                    }
                    public void recover(BucketWriteScope captured) { }
                    public boolean isSessionGrant(BucketData bucket) {
                        return session.getInstanceId().equals(bucket.getOwnerInstanceId());
                    }
                };
                try (BucketLeaseManager manager = new BucketLeaseManager(operations, Duration.ofSeconds(10),
                        1, System::nanoTime)) {
                    manager.processBucket(repository.getOwnership(0));
                    BucketWriteScope original = manager.currentScope(0).orElseThrow();
                    jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms="
                            + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)+5000 WHERE id=0");
                    long oldExpiry = repository.getOwnership(0).getLeaseExpireAt().toEpochMilli();
                    loseNextCommit.set(true);
                    manager.processBucket(repository.getOwnership(0));
                    assertFalse(loseNextCommit.get(), "The real commit must have been reached");
                    BucketData committed = repository.getOwnership(0);
                    assertTrue(committed.getLeaseExpireAt().toEpochMilli() > oldExpiry,
                            "The renewal committed before its acknowledgement was lost");
                    assertEquals(original.getEpoch(), committed.getEpoch());
                    assertTrue(manager.currentScope(0).isEmpty(), "Unknown commit outcome must isolate locally");

                    manager.processBucket(committed);
                    assertTrue(original.sameGrant(manager.currentScope(0).orElseThrow()));
                    assertEquals(original.getEpoch(), repository.getOwnership(0).getEpoch());
                    assertEquals(1, acquisitions.get(), "Confirmation must renew, not claim another epoch");

                    jdbc.update("UPDATE ast_buckets SET lease_expire_at_ms=0 WHERE id=0");
                    manager.processBucket(repository.getOwnership(0));
                    assertTrue(manager.currentScope(0).isEmpty());
                    manager.processBucket(repository.getOwnership(0));
                    assertTrue(manager.currentScope(0).isEmpty(), "Expired grant cannot self-claim");
                    assertEquals(1, acquisitions.get());
                    assertEquals(original.getEpoch(), repository.getOwnership(0).getEpoch());
                }
            }
        } finally {
            admin.execute("DROP DATABASE " + schema);
        }
    }

    private static final class CommitAckDataSource extends AbstractDataSource {
        private final DataSource delegate;
        private final AtomicBoolean loseNextCommit;

        private CommitAckDataSource(DataSource delegate, AtomicBoolean loseNextCommit) {
            this.delegate = delegate;
            this.loseNextCommit = loseNextCommit;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return wrap(delegate.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return wrap(delegate.getConnection(username, password));
        }

        private Connection wrap(Connection connection) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        try {
                            Object value = method.invoke(connection, arguments);
                            if (method.getName().equals("commit") && loseNextCommit.compareAndSet(true, false)) {
                                throw new SQLException("Injected loss after database commit");
                            }
                            return value;
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }
}
