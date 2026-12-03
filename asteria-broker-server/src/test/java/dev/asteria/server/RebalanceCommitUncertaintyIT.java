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

class RebalanceCommitUncertaintyIT {
    @Test
    void coordinatorReadsBackCommittedTermAfterCommitThrows() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url);
        String name = "p4commit_" + UUID.randomUUID().toString().replace("-", "");
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try {
            String isolated = url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + name);
            var raw = new DriverManagerDataSource(isolated, user, password);
            Flyway.configure().dataSource(raw).load().migrate();
            var fault = new CommitFaultSource(raw);
            var buckets = new JdbcBucketStore(fault);
            buckets.initialize(64, List.of("a"));
            try (BrokerSession session = buckets.openSession("a", "http://a")) {
                var store = new JdbcRebalanceStore(fault);
                store.setReady(session, true);
                var ownership = new JdbcBucketOwnershipRepository(fault);
                try (var manager = new BucketLeaseManager(ownership, session, Duration.ofSeconds(10), 8)) {
                    var values = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(
                            java.util.Map.of("asteria.broker.id", "a", "asteria.broker.rebalance-check-interval", "50ms",
                                    "asteria.broker.rebalance-membership-stable-duration", "50ms"));
                    var binder = new org.springframework.boot.context.properties.bind.Binder(values);
                    var properties = binder.bind("asteria.broker", org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                            .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT)).get();
                    var neverStarted = new RebalanceController(store, buckets, session, manager, new BucketActivity(),
                            properties, new RebalanceMigrationPolicy());
                    assertThrows(IllegalStateException.class, session::close);
                    neverStarted.close();
                    neverStarted.close();
                    assertTrue(session.isValid());
                    try (var controller = new RebalanceController(store, buckets, session, manager, new BucketActivity(),
                            properties, new RebalanceMigrationPolicy())) {
                        fault.armed.set(true);
                        controller.start(() -> true, () -> true);
                        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                        JdbcTemplate jdbc = new JdbcTemplate(raw);
                        while (System.nanoTime() < deadline && (!fault.fired.get() || jdbc.queryForObject(
                                "SELECT stable_since_ms FROM ast_rebalance_control WHERE id=1", Long.class) == null)) {
                            java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
                        }
                        assertTrue(fault.fired.get(), "Actual coordinator commit fault was injected");
                        assertEquals(1L, jdbc.queryForObject("SELECT coordination_epoch FROM ast_rebalance_control WHERE id=1", Long.class));
                        assertNotNull(jdbc.queryForObject("SELECT stable_since_ms FROM ast_rebalance_control WHERE id=1", Long.class));
                    }
                }
            }
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }

    private static final class CommitFaultSource extends DelegatingDataSource {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicBoolean fired = new AtomicBoolean();

        private CommitFaultSource(javax.sql.DataSource target) {
            super(target);
        }

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = super.getConnection();
            AtomicBoolean coordinatorWrite = new AtomicBoolean();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        try {
                            if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                                    && args[0] instanceof String sql && sql.startsWith("UPDATE ast_rebalance_control SET coordinator_broker_id=")) {
                                coordinatorWrite.set(true);
                            }
                            Object result = method.invoke(connection, args);
                            if ("commit".equals(method.getName()) && coordinatorWrite.get() && armed.get()
                                    && fired.compareAndSet(false, true)) {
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
