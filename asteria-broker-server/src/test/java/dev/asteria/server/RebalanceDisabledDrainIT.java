package dev.asteria.server;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.broker.cluster.BucketLeaseManager;
import dev.asteria.storage.*;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.junit.jupiter.api.Assertions.*;

class RebalanceDisabledDrainIT {
    @Test
    void disabledRetiringBrokerStillAdvancesOtherCoordinatorsReservations() {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url);
        String name = "p4disabled_" + UUID.randomUUID().toString().replace("-", "");
        var admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        try {
            var source = new DriverManagerDataSource(url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + name), user, password);
            Flyway.configure().dataSource(source).placeholders(java.util.Map.of("bucketCount", "8")).load().migrate();
            var buckets = new JdbcBucketStore(source);
            buckets.initialize(8, List.of("a"));
            var store = new JdbcRebalanceStore(source);
            var jdbc = new JdbcTemplate(source);
            try (var a = buckets.openSession("a", "http://a"); var b = buckets.openSession("b", "http://b")) {
                store.setReady(b, true);
                store.requestDrain(a);
                try (var manager = new BucketLeaseManager(new JdbcBucketOwnershipRepository(source), a, Duration.ofSeconds(2), 8)) {
                    manager.start(scope -> {});
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    while (System.nanoTime() < deadline && manager.currentScope(0).isEmpty()) {
                        java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
                    }
                    assertTrue(manager.currentScope(0).isPresent());
                    var lease = store.acquireLease(b, Duration.ofSeconds(30));
                    assertNotNull(lease);
                    assertTrue(store.refreshPlan(b, lease.getCoordinationEpoch(), Duration.ofMillis(1)));
                    jdbc.update("UPDATE ast_rebalance_control SET stable_since_ms=0");
                    assertTrue(store.refreshPlan(b, lease.getCoordinationEpoch(), Duration.ofMillis(1)));
                    assertFalse(store.reserveReady(b, lease.getCoordinationEpoch(), new RebalanceMigrationPolicy()).isEmpty());
                    var values = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource(
                            java.util.Map.of("asteria.broker.id", "a", "asteria.broker.bucket-count", "8",
                                    "asteria.broker.rebalance-enabled", "false", "asteria.broker.rebalance-migration-interval", "50ms"));
                    var properties = new org.springframework.boot.context.properties.bind.Binder(values).bind("asteria.broker",
                            org.springframework.boot.context.properties.bind.Bindable.of(BrokerProperties.class)
                                    .withBindMethod(org.springframework.boot.context.properties.bind.BindMethod.VALUE_OBJECT)).get();
                    try (var controller = new RebalanceController(store, buckets, a, manager, new BucketActivity(), properties,
                            new RebalanceMigrationPolicy())) {
                        controller.start(() -> true, () -> true);
                        deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                        while (System.nanoTime() < deadline && jdbc.queryForObject(
                                "SELECT COUNT(*) FROM ast_bucket_transfers WHERE origin='AUTO'", Integer.class) == 0) {
                            java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
                        }
                        assertTrue(jdbc.queryForObject("SELECT COUNT(*) FROM ast_bucket_transfers WHERE origin='AUTO'", Integer.class) > 0);
                        assertEquals("b", jdbc.queryForObject("SELECT coordinator_broker_id FROM ast_rebalance_control WHERE id=1", String.class));
                    }
                }
            }
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
