package dev.asteria.server;

import dev.asteria.storage.BrokerSession;
import dev.asteria.storage.JdbcRebalanceStore;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.junit.jupiter.api.Assertions.*;

class RebalanceRetirementHttpIT {
    @Test
    void identityLossAroundCancellationCommitCannotLeaveReadinessPublished() throws Exception {
        for (String phase : new String[]{"before-commit", "before-timeout", "before-timeout-throw", "after-commit"}) {
            try (Fixture f = new Fixture()) {
                f.store.requestDrain(f.session);
                f.source.mode.set(phase);
                var executor = Executors.newFixedThreadPool(2);
                try {
                    var cancel = executor.submit(() -> f.post("/drain/cancel"));
                    assertTrue(f.source.entered.await(10, TimeUnit.SECONDS), phase);
                    var identityField = BrokerSession.class.getDeclaredField("identity");
                    identityField.setAccessible(true);
                    ((dev.asteria.storage.BrokerIdentityLock) identityField.get(f.session)).close();
                    var identityCheck = executor.submit(f.runtime::isReady);
                    if ("before-commit".equals(phase)) {
                        assertThrows(java.util.concurrent.TimeoutException.class, () -> identityCheck.get(300, TimeUnit.MILLISECONDS));
                    } else if (phase.startsWith("before-timeout")) {
                        assertFalse(identityCheck.get(20, TimeUnit.SECONDS), "Both withdrawal writes must time out while COMMIT is held");
                    } else {
                        assertFalse(identityCheck.get(10, TimeUnit.SECONDS));
                    }
                    f.source.release.countDown();
                    assertFalse(identityCheck.get(10, TimeUnit.SECONDS));
                    assertEquals(503, cancel.get(15, TimeUnit.SECONDS).statusCode());
                    assertFalse(f.ready(), "Identity loss " + phase + " must withdraw readiness");
                    assertFalse(f.jdbc.queryForObject("SELECT failover_ready FROM ast_brokers WHERE id=?", Boolean.class, f.id));
                } finally {
                    f.source.release.countDown();
                    executor.shutdownNow();
                }
            }
        }
    }

    @Test
    void cancellationSerializesWithStopAndNeverPublishesAfterward() throws Exception {
        try (Fixture f = new Fixture()) {
            f.store.requestDrain(f.session);
            f.source.mode.set("barrier");
            var executor = Executors.newFixedThreadPool(2);
            try {
                var cancel = executor.submit(() -> f.post("/drain/cancel"));
                assertTrue(f.source.entered.await(10, TimeUnit.SECONDS));
                var stop = executor.submit((Runnable) f.runtime::stop);
                assertThrows(java.util.concurrent.TimeoutException.class, () -> stop.get(300, TimeUnit.MILLISECONDS));
                f.source.release.countDown();
                assertEquals(202, cancel.get(15, TimeUnit.SECONDS).statusCode());
                stop.get(30, TimeUnit.SECONDS);
                assertFalse(f.ready());
                assertEquals(503, f.post("/drain/cancel").statusCode());
                assertFalse(f.ready());
            } finally {
                f.source.release.countDown();
                executor.shutdownNow();
            }
        }
    }

    @Test
    void transactionStartAndUnknownCommitReturn503AndRetryIdempotently() throws Exception {
        try (Fixture f = new Fixture()) {
            f.source.mode.set("start");
            assertEquals(503, f.post("/drain").statusCode());
            assertFalse(f.draining());
            f.source.mode.set("commit");
            assertEquals(503, f.post("/drain").statusCode());
            assertTrue(f.draining(), "Injected exception followed an actual successful COMMIT");
            Long original = f.jdbc.queryForObject("SELECT drain_requested_at_ms FROM ast_brokers WHERE id=?", Long.class, f.id);
            assertEquals(202, f.post("/drain").statusCode());
            assertEquals(original, f.jdbc.queryForObject("SELECT drain_requested_at_ms FROM ast_brokers WHERE id=?", Long.class, f.id));
            f.source.mode.set("commit");
            assertEquals(503, f.post("/drain/cancel").statusCode());
            assertFalse(f.draining(), "The cancellation commit actually succeeded");
            assertFalse(f.ready(), "An uncertain readiness publication must be withdrawn");
            assertEquals(202, f.post("/drain/cancel").statusCode());
            assertTrue(f.ready(), "A successful retry can restore current application readiness");
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final String id = "retire-" + UUID.randomUUID();
        private final String schema = "p4http_" + UUID.randomUUID().toString().replace("-", "");
        private final JdbcTemplate admin;
        private final JdbcTemplate jdbc;
        private final FaultSource source;
        private final ConfigurableApplicationContext context;
        private final BrokerRuntime runtime;
        private final BrokerSession session;
        private final JdbcRebalanceStore store;
        private final HttpClient client = HttpClient.newHttpClient();
        private final String address;

        private Fixture() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
            assertNotNull(url);
            admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
            admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
            var raw = new DriverManagerDataSource(url.replaceFirst("/[^/?]+(?=\\?|$)", "/" + schema), user, password);
            jdbc = new JdbcTemplate(raw);
            source = new FaultSource(raw);
            var settings = new HashMap<String, Object>();
            settings.put("server.port", "0");
            settings.put("asteria.broker.id", id);
            settings.put("asteria.broker.rpc-port", "0");
            settings.put("logging.level.root", "WARN");
            var app = new SpringApplication(BrokerApplication.class);
            app.addInitializers(candidate -> {
                candidate.getEnvironment().getPropertySources().addFirst(new MapPropertySource("retirement-test", settings));
                candidate.getBeanFactory().registerSingleton("dataSource", source);
            });
            context = app.run();
            runtime = context.getBean(BrokerRuntime.class);
            session = context.getBean(BrokerSession.class);
            store = context.getBean(JdbcRebalanceStore.class);
            address = "http://127.0.0.1:" + ((ServletWebServerApplicationContext) context).getWebServer().getPort();
        }

        private HttpResponse<String> post(String path) throws Exception {
            var request = HttpRequest.newBuilder(URI.create(address + "/api/v1/brokers/" + id + path))
                    .timeout(Duration.ofSeconds(30)).POST(HttpRequest.BodyPublishers.noBody()).build();
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }

        private boolean ready() { return jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id=?", Boolean.class, id); }
        private boolean draining() { return jdbc.queryForObject("SELECT drain_requested FROM ast_brokers WHERE id=?", Boolean.class, id); }
        public void close() { source.release.countDown(); context.close(); admin.execute("DROP DATABASE " + schema); }
    }

    private static final class FaultSource extends DelegatingDataSource {
        private final AtomicReference<String> mode = new AtomicReference<>("");
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private FaultSource(DriverManagerDataSource source) { super(source); }
        @Override
        public Connection getConnection() throws SQLException {
            boolean http = Thread.currentThread().getName().contains("http-nio");
            if (http && mode.compareAndSet("start", "")) throw new SQLException("injected transaction start failure");
            if (http && mode.compareAndSet("barrier", "")) {
                entered.countDown();
                try {
                    if (!release.await(30, TimeUnit.SECONDS)) throw new SQLException("cancel barrier timed out");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new SQLException(failure);
                }
            }
            Connection connection = super.getConnection();
            String commitMode = "";
            if (http) {
                for (String candidate : new String[]{"commit", "before-commit", "before-timeout", "before-timeout-throw", "after-commit"}) {
                    if (mode.compareAndSet(candidate, "")) {
                        commitMode = candidate;
                        break;
                    }
                }
            }
            final String selected = commitMode;
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        try {
                            if ("commit".equals(method.getName()) && ("before-commit".equals(selected)
                                    || selected.startsWith("before-timeout"))) awaitBarrier();
                            Object result = method.invoke(connection, args);
                            if ("commit".equals(method.getName()) && "after-commit".equals(selected)) awaitBarrier();
                            if ("commit".equals(method.getName()) && ("commit".equals(selected)
                                    || "before-timeout-throw".equals(selected))) throw new SQLException("injected after successful COMMIT");
                            return result;
                        } catch (InvocationTargetException failure) { throw failure.getCause(); }
                    });
        }

        private void awaitBarrier() throws SQLException {
            entered.countDown();
            try {
                if (!release.await(30, TimeUnit.SECONDS)) throw new SQLException("commit barrier timed out");
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new SQLException(failure);
            }
        }
    }
}
