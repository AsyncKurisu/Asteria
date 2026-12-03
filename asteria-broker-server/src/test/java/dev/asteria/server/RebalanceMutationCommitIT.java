package dev.asteria.server;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.broker.cluster.BucketLeaseManager;
import dev.asteria.storage.*;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.junit.jupiter.api.Assertions.*;

class RebalanceMutationCommitIT {
    @Test
    void planCommitUncertaintyDoesNotGenerateAnotherPlan() {
        verify("UPDATE ast_rebalance_control SET plan_generation=", false);
    }

    @Test
    void reservationCommitUncertaintyDoesNotDuplicateSourceStarts() {
        verify("UPDATE ast_rebalance_intents SET status='READY'", true);
    }

    @Test
    void sourceStartCommitUncertaintyDoesNotDuplicateTransfer() {
        verify("UPDATE ast_rebalance_intents SET status='DRAINING'", true);
    }

    private void verify(String sqlPrefix, boolean requireHandoff) {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url);
        String name = "p4mutation_" + UUID.randomUUID().toString().replace("-", "");
        var admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try {
            var raw = new DriverManagerDataSource(url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + name), user, password);
            Flyway.configure().dataSource(raw).placeholders(java.util.Map.of("bucketCount", "8")).load().migrate();
            var fault = new CommitFaultSource(raw, sqlPrefix);
            var buckets = new JdbcBucketStore(fault);
            buckets.initialize(8, List.of("a"));
            var store = new JdbcRebalanceStore(fault);
            var jdbc = new JdbcTemplate(raw);
            try (var a = buckets.openSession("a", "http://a"); var b = buckets.openSession("b", "http://b")) {
                store.setReady(a, true);
                store.setReady(b, true);
                var ownership = new JdbcBucketOwnershipRepository(fault);
                try (var manager = new BucketLeaseManager(ownership, a, Duration.ofSeconds(2), 8)) {
                    manager.start(scope -> {});
                    long grantDeadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    while (System.nanoTime() < grantDeadline && manager.currentScope(0).isEmpty()) {
                        java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
                    }
                    assertTrue(manager.currentScope(0).isPresent());
                    var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(
                            java.util.Map.of("asteria.broker.id", "a", "asteria.broker.bucket-count", "8",
                                    "asteria.broker.rebalance-check-interval", "50ms",
                                    "asteria.broker.rebalance-membership-stable-duration", "100ms",
                                    "asteria.broker.rebalance-migration-interval", "100ms"));
                    var binder = new org.springframework.boot.context.properties.bind.Binder(source);
                    var properties = binder.bind("asteria.broker", org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                            .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT)).get();
                    var policy = new RebalanceMigrationPolicy(4, 2, Duration.ofMillis(100), Duration.ofMinutes(5),
                            3, Duration.ofSeconds(5), ignored -> 0);
                    var activity = new BucketActivity();
                    var held = new java.util.ArrayList<BucketActivity.Activity>();
                    boolean sourceFault = sqlPrefix.contains("status='DRAINING'");
                    if (sourceFault) {
                        for (int bucket = 0; bucket < 8; bucket++) held.add(activity.begin(bucket));
                    }
                    try (var controller = new RebalanceController(store, buckets, a, manager, activity, properties, policy)) {
                        fault.armed.set(true);
                        controller.start(() -> true, () -> true);
                        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                        while (System.nanoTime() < deadline && !fault.fired.get()) {
                            buckets.heartbeat(a);
                            buckets.heartbeat(b);
                            java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
                        }
                        assertTrue(fault.fired.get(), "Fault must follow a real matching commit");
                        Long committedGeneration = jdbc.queryForObject("SELECT plan_generation FROM ast_rebalance_control WHERE id=1", Long.class);
                        var committedIntents = jdbc.queryForList("SELECT id,source_broker_id,target_broker_id FROM ast_rebalance_intents ORDER BY id");
                        String committedTransfer = sourceFault ? jdbc.queryForObject(
                                "SELECT id FROM ast_bucket_transfers WHERE origin='AUTO' ORDER BY created_at_ms LIMIT 1", String.class) : null;
                        String committedIntent = sourceFault ? jdbc.queryForObject(
                                "SELECT intent_id FROM ast_bucket_transfers WHERE id=?", String.class, committedTransfer) : null;
                        fault.release.countDown();
                        while (System.nanoTime() < deadline && (!fault.fired.get() ||
                                (sourceFault ? fault.sourceTurns.get() < 2 : fault.checkTurns.get() < 2) || (requireHandoff &&
                                jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers WHERE origin='AUTO'", Integer.class) == 0))) {
                            buckets.heartbeat(a);
                            buckets.heartbeat(b);
                            java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                        }
                        assertTrue(fault.fired.get(), "Fault must follow a real matching commit");
                        assertTrue(sourceFault ? fault.sourceTurns.get() >= 2 : fault.checkTurns.get() >= 2,
                                "The same consumer must complete two post-fault database reads");
                        assertEquals(1L, jdbc.queryForObject("SELECT coordination_epoch FROM ast_rebalance_control WHERE id=1", Long.class));
                        assertEquals(1L, jdbc.queryForObject("SELECT plan_generation FROM ast_rebalance_control WHERE id=1", Long.class));
                        assertEquals(committedGeneration, jdbc.queryForObject("SELECT plan_generation FROM ast_rebalance_control WHERE id=1", Long.class));
                        for (var committed : committedIntents) {
                            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_intents WHERE id=? "
                                            + "AND source_broker_id=? AND target_broker_id=? AND attempt_count<=1", Integer.class,
                                    committed.get("id"), committed.get("source_broker_id"), committed.get("target_broker_id")));
                        }
                        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM ast_rebalance_intents WHERE attempt_count>1", Integer.class));
                        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM (SELECT intent_id FROM ast_bucket_transfers WHERE intent_id IS NOT NULL GROUP BY intent_id HAVING COUNT(*)>1) duplicate_transfers", Integer.class));
                        if (requireHandoff) {
                            assertTrue(jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers WHERE origin='AUTO'", Integer.class) > 0);
                        }
                        if (sourceFault) {
                            String transfer = committedTransfer;
                            String intent = committedIntent;
                            assertEquals("DRAINING", jdbc.queryForObject("SELECT status FROM ast_bucket_transfers WHERE id=?", String.class, transfer));
                            assertEquals(1, jdbc.queryForObject("SELECT attempt_count FROM ast_rebalance_intents WHERE id=?", Integer.class, intent));
                            held.forEach(BucketActivity.Activity::close);
                            while (System.nanoTime() < deadline && !"COMPLETED".equals(jdbc.queryForObject(
                                    "SELECT status FROM ast_bucket_transfers WHERE id=?", String.class, transfer))) {
                                buckets.heartbeat(a);
                                buckets.heartbeat(b);
                                java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
                            }
                            assertEquals("COMPLETED", jdbc.queryForObject("SELECT status FROM ast_bucket_transfers WHERE id=?", String.class, transfer));
                            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers WHERE intent_id=?", Integer.class, intent));
                            assertEquals(1, jdbc.queryForObject("SELECT attempt_count FROM ast_rebalance_intents WHERE id=?", Integer.class, intent));
                        }
                    } finally {
                        fault.release.countDown();
                        held.forEach(BucketActivity.Activity::close);
                    }
                }
            }
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }

    private static final class CommitFaultSource extends DelegatingDataSource {
        private final String sqlPrefix;
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicBoolean fired = new AtomicBoolean();
        private final java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        private final java.util.concurrent.atomic.AtomicInteger checkTurns = new java.util.concurrent.atomic.AtomicInteger();
        private final java.util.concurrent.atomic.AtomicInteger sourceTurns = new java.util.concurrent.atomic.AtomicInteger();

        private CommitFaultSource(javax.sql.DataSource target, String sqlPrefix) {
            super(target);
            this.sqlPrefix = sqlPrefix;
        }

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = super.getConnection();
            AtomicBoolean marked = new AtomicBoolean();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        try {
                            if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                                    && args[0] instanceof String sql && sql.startsWith(sqlPrefix)) {
                                marked.set(true);
                            }
                            Object result = method.invoke(connection, args);
                            if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                                    && args[0] instanceof String sql && result instanceof java.sql.PreparedStatement statement) {
                                boolean checkRead = Thread.currentThread().getName().startsWith("rebalance-check-")
                                        && sql.startsWith("SELECT * FROM ast_brokers WHERE id=? AND instance_id=? AND status='ONLINE' FOR SHARE");
                                boolean sourceRead = Thread.currentThread().getName().startsWith("rebalance-source-")
                                        && sql.startsWith("SELECT id FROM ast_rebalance_intents WHERE source_broker_id=?");
                                if (checkRead || sourceRead) {
                                    return Proxy.newProxyInstance(java.sql.PreparedStatement.class.getClassLoader(),
                                            new Class<?>[]{java.sql.PreparedStatement.class}, (ignored, call, parameters) -> {
                                                try {
                                                    Object value = call.invoke(statement, parameters);
                                                    if ("executeQuery".equals(call.getName()) && fired.get()) {
                                                        (checkRead ? checkTurns : sourceTurns).incrementAndGet();
                                                    }
                                                    return value;
                                                } catch (InvocationTargetException failure) { throw failure.getCause(); }
                                            });
                                }
                            }
                            if ("commit".equals(method.getName()) && marked.get() && armed.get() && fired.compareAndSet(false, true)) {
                                if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) {
                                    throw new SQLException("post-commit test barrier timed out");
                                }
                                throw new SQLException("injected after successful commit");
                            }
                            return result;
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }
    }
}
