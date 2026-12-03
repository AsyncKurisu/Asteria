package dev.asteria.storage;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import static org.junit.jupiter.api.Assertions.*;

/** Real committed ownership is confirmed after the caller loses the COMMIT response. */
class BrokerFailoverCommitIT {
    @Test
    void lostCommitResponseIsConfirmedWithoutClaimingOrIncrementingAgain() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            CommitResponseLoss source = new CommitResponseLoss(schema.source);
            JdbcBucketStore store = new JdbcBucketStore(source);
            store.initialize(64, List.of("dead"));
            JdbcBucketOwnershipRepository repository = new JdbcBucketOwnershipRepository(source);
            try (BrokerSession candidate = store.openSession("candidate", "candidate")) {
                store.setFailoverReady(candidate, true);
                schema.jdbc.update("INSERT INTO ast_bucket_transfers(id,bucket_id,source_broker_id,target_broker_id,"
                        + "status,created_at_ms,source_epoch) VALUES('uncertain',0,'dead','candidate','DRAINING',1,1)");
                schema.jdbc.update("UPDATE ast_buckets SET state='DRAINING',transfer_id='uncertain' WHERE id=0");
                schema.expire(0);
                BucketData expected = repository.getOwnership(0);

                source.armed.set(true);
                assertThrows(RuntimeException.class, () -> repository.tryFailover(expected, candidate));
                assertEquals(1, source.responsesLost.get(), "The failure must occur after a real COMMIT");
                assertEquals("ABORTED_FAILOVER", store.getTransfer("uncertain").getStatus());
                assertEquals("SOURCE_LEASE_EXPIRED", store.getTransfer("uncertain").getBlockedReason());
                var committed = schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0");
                var aborted = schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE id='uncertain'");

                BucketOwnershipResult confirmed = repository.confirmFailover(expected, candidate);
                assertTrue(confirmed.isApplied());
                assertEquals("candidate", confirmed.getOwnership().getOwnerBrokerId());
                assertEquals(candidate.getInstanceId(), confirmed.getOwnership().getOwnerInstanceId());
                assertEquals(expected.getEpoch() + 1, confirmed.getOwnership().getEpoch());
                assertEquals("RECOVERING", confirmed.getOwnership().getState());
                assertTrue(repository.confirmFailover(expected, candidate).isApplied());
                assertEquals(committed, schema.jdbc.queryForMap("SELECT * FROM ast_buckets WHERE id=0"));
                assertEquals(aborted, schema.jdbc.queryForMap("SELECT * FROM ast_bucket_transfers WHERE id='uncertain'"));
            }
        }
    }

    private static final class CommitResponseLoss extends DelegatingDataSource {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicInteger responsesLost = new AtomicInteger();

        private CommitResponseLoss(DataSource source) {
            super(source);
        }

        @Override
        public Connection getConnection() throws SQLException {
            return wrap(super.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return wrap(super.getConnection(username, password));
        }

        private Connection wrap(Connection connection) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, arguments) -> {
                        Object result;
                        try {
                            result = method.invoke(connection, arguments);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                        if (method.getName().equals("commit") && armed.compareAndSet(true, false)) {
                            responsesLost.incrementAndGet();
                            throw new SQLException("Injected loss after successful COMMIT", "08006");
                        }
                        return result;
                    });
        }
    }
}
