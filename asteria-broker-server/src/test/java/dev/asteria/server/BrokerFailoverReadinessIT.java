package dev.asteria.server;

import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.JdbcBucketStore;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.net.URI;
import java.time.Instant;
import java.util.HashMap;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Verifies readiness against the real application lifecycle and a dedicated MySQL schema. */
class BrokerFailoverReadinessIT {
    @Test
    void applicationReadyPublishesAddressAndHeartbeatCannotUndoWithdrawal() throws Exception {
        verifyReadiness(true);
    }

    @Test
    void disabledFailoverStillServesButNeverPublishesCandidateReadiness() throws Exception {
        verifyReadiness(false);
    }

    private void verifyReadiness(boolean enabled) throws Exception {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        assertNotNull(url, "real MySQL URL required");
        assertNotNull(user, "real MySQL user required");
        String name = "p4_ready_" + UUID.randomUUID().toString().replace("-", "");
        String broker = "ready-" + UUID.randomUUID();
        JdbcTemplate admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        String isolatedUrl = url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + name);
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(isolatedUrl, user, password));
        var settings = new HashMap<String, Object>();
        settings.put("server.port", "0");
        settings.put("spring.datasource.url", isolatedUrl);
        settings.put("spring.datasource.username", user);
        settings.put("spring.datasource.password", password == null ? "" : password);
        settings.put("asteria.broker.id", broker);
        settings.put("asteria.broker.rpc-port", "0");
        settings.put("asteria.broker.initial-broker-ids", broker);
        settings.put("asteria.broker.failover-enabled", Boolean.toString(enabled));
        settings.put("asteria.broker.rebalance-check-interval", "100ms");
        settings.put("asteria.broker.rebalance-membership-stable-duration", "100ms");
        settings.put("logging.level.root", "WARN");
        settings.put("logging.level.org.springframework", "WARN");
        SpringApplication application = new SpringApplication(BrokerApplication.class);
        application.addInitializers(context -> context.getEnvironment().getPropertySources()
                .addFirst(new MapPropertySource("isolated-failover-readiness", settings)));
        try {
            try (ConfigurableApplicationContext context = application.run()) {
                BrokerRuntime runtime = context.getBean(BrokerRuntime.class);
                BrokerSession session = context.getBean(BrokerSession.class);
                JdbcBucketStore store = context.getBean(JdbcBucketStore.class);
                assertTrue(runtime.isReady());
                assertEquals(enabled, jdbc.queryForObject(
                        "SELECT failover_ready FROM ast_brokers WHERE id=? AND instance_id=?", Boolean.class,
                        broker, session.getInstanceId()));
                assertTrue(jdbc.queryForObject(
                        "SELECT rebalance_ready FROM ast_brokers WHERE id=? AND instance_id=?", Boolean.class,
                        broker, session.getInstanceId()), "Rebalance readiness is independent of failover");
                long deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
                while (System.nanoTime() < deadline && jdbc.queryForObject(
                        "SELECT coordination_epoch FROM ast_rebalance_control WHERE id=1", Long.class) == 0L) {
                    java.util.concurrent.locks.LockSupport.parkNanos(java.time.Duration.ofMillis(20).toNanos());
                }
                assertTrue(jdbc.queryForObject("SELECT coordination_epoch FROM ast_rebalance_control WHERE id=1",
                        Long.class) > 0, "Ready Broker eventually acquires a coordinator term");
                String address = jdbc.queryForObject("SELECT http_address FROM ast_brokers WHERE id=?", String.class, broker);
                assertEquals(((ServletWebServerApplicationContext) context).getWebServer().getPort(), URI.create(address).getPort());
                var client = java.net.http.HttpClient.newHttpClient();
                var status = client.send(java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/rebalance")).GET().build(),
                        java.net.http.HttpResponse.BodyHandlers.ofString());
                assertEquals(200, status.statusCode());
                var drain = java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/brokers/" + broker + "/drain"))
                        .POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build();
                assertEquals(202, client.send(drain, java.net.http.HttpResponse.BodyHandlers.ofString()).statusCode());
                assertEquals(202, client.send(drain, java.net.http.HttpResponse.BodyHandlers.ofString()).statusCode());
                assertTrue(jdbc.queryForObject("SELECT drain_requested FROM ast_brokers WHERE id=?", Boolean.class, broker));
                assertFalse(jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
                var brokerView = client.send(java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/brokers")).GET().build(),
                        java.net.http.HttpResponse.BodyHandlers.ofString());
                assertEquals(200, brokerView.statusCode());
                assertTrue(brokerView.body().contains("\"retirementStatus\":\"BLOCKED\""), brokerView.body());
                assertTrue(brokerView.body().contains("NO_ELIGIBLE_TARGET"), brokerView.body());
                var cancel = java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/brokers/" + broker + "/drain/cancel"))
                        .POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build();
                assertEquals(202, client.send(cancel, java.net.http.HttpResponse.BodyHandlers.ofString()).statusCode());
                assertTrue(jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
                store.registerBroker("other", "http://other:8080", Instant.now());
                var wrong = java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/brokers/other/drain"))
                        .POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build();
                var wrongResponse = client.send(wrong, java.net.http.HttpResponse.BodyHandlers.ofString());
                assertEquals(409, wrongResponse.statusCode());
                assertTrue(wrongResponse.body().contains("http://other:8080"), wrongResponse.body());
                assertEquals(202, client.send(drain, java.net.http.HttpResponse.BodyHandlers.ofString()).statusCode());
                jdbc.update("UPDATE ast_buckets SET owner_broker_id='other' WHERE owner_broker_id=?", broker);
                var activity = context.getBean(dev.asteria.broker.task.TaskService.class).activity().begin(0);
                try {
                    var activeView = client.send(java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/brokers")).GET().build(),
                            java.net.http.HttpResponse.BodyHandlers.ofString());
                    assertFalse(activeView.body().contains("\"retirementStatus\":\"DRAINED\""), activeView.body());
                } finally {
                    activity.close();
                }
                var drainedView = client.send(java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/brokers")).GET().build(),
                        java.net.http.HttpResponse.BodyHandlers.ofString());
                assertTrue(drainedView.body().contains("\"retirementStatus\":\"DRAINED\""), drainedView.body());
                assertTrue(drainedView.body().contains("\"localIdle\":null"), drainedView.body());
                jdbc.execute("RENAME TABLE ast_rebalance_control TO ast_rebalance_control_unavailable");
                try {
                    var unavailable = client.send(java.net.http.HttpRequest.newBuilder(URI.create(address + "/api/v1/rebalance")).GET().build(),
                            java.net.http.HttpResponse.BodyHandlers.ofString());
                    assertEquals(503, unavailable.statusCode());
                } finally {
                    jdbc.execute("RENAME TABLE ast_rebalance_control_unavailable TO ast_rebalance_control");
                }
                runtime.stop();
                assertFalse(jdbc.queryForObject("SELECT failover_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
                assertFalse(jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
                store.heartbeat(session);
                assertFalse(jdbc.queryForObject("SELECT failover_ready FROM ast_brokers WHERE id=?", Boolean.class, broker),
                        "A heartbeat must not turn a stopped candidate back on");
                assertFalse(jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
            }
            assertEquals("OFFLINE", jdbc.queryForObject("SELECT status FROM ast_brokers WHERE id=?", String.class, broker));
            assertFalse(jdbc.queryForObject("SELECT failover_ready FROM ast_brokers WHERE id=?", Boolean.class, broker));
        } finally {
            admin.execute("DROP DATABASE " + name);
        }
    }
}
