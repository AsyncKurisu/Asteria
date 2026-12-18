package dev.asteria.test;

import dev.asteria.common.json.Json;
import dev.asteria.remote.RpcServer;
import dev.asteria.server.BrokerApplication;
import dev.asteria.worker.*;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class TriggerHttpIT {
    private static com.fasterxml.jackson.databind.JsonNode parse(String json) {
        return Json.read(json, com.fasterxml.jackson.databind.JsonNode.class);
    }

    @Test
    void httpDraftPublishFireAndHierarchyUseRealMySqlAndNetty() throws Exception {
        SpringApplication application = new SpringApplication(BrokerApplication.class);
        try (IsolatedDatabase database = new IsolatedDatabase("p4_http_");
             var context = (ServletWebServerApplicationContext) application.run(
                "--server.port=0", "--spring.datasource.hikari.connection-timeout=1000", "--logging.level.root=INFO", "--asteria.broker.rpc-port=0",
                "--asteria.broker.bucket-renew-interval=1s", "--asteria.broker.id=it-" + UUID.randomUUID(),
                "--spring.datasource.url=" + database.source().getUrl(), "--spring.datasource.username=" + System.getenv("ASTERIA_TEST_MYSQL_USER"),
                "--spring.datasource.password=" + System.getenv().getOrDefault("ASTERIA_TEST_MYSQL_PASSWORD", ""))) {
            awaitAllBuckets(context);
            String app = "http-" + UUID.randomUUID();
            String workerId = UUID.randomUUID().toString();
            try (WorkerRuntime worker = new WorkerRuntime(workerId, app, "localhost", 0, Map.of(),
                    new WorkerContext(new ExecutorRegistry(Map.of("echo", task -> task.setResult(task.getParameters()))), 1, 2),
                    List.of(context.getBean(RpcServer.class).address()), Duration.ofMillis(100), Duration.ofMillis(50), Duration.ofSeconds(3))) {
                worker.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (worker.registeredBrokerCount() == 0 && System.nanoTime() < deadline) {
                    Thread.sleep(20);
                }
                assertEquals(1, worker.registeredBrokerCount());
                String base = "http://127.0.0.1:" + context.getWebServer().getPort() + "/api/v1";
                HttpClient client = HttpClient.newHttpClient();
                String workerEndpoint = base + "/workers/" + workerId;
                assertEquals(404, send(client, base + "/workers/missing/disable", "POST", "{}").statusCode());
                assertEquals(204, send(client, workerEndpoint + "/disable", "POST", "{}").statusCode());
                assertEquals(204, send(client, workerEndpoint + "/disable", "POST", "{}").statusCode());
                assertEquals(1, worker.registeredBrokerCount(), "Disable does not disconnect Worker");
                assertEquals(204, send(client, workerEndpoint + "/enable", "POST", "{}").statusCode());
                assertEquals(400, send(client, base + "/triggers", "POST", "{\"name\":\"\"}").statusCode());
                assertEquals(404, send(client, base + "/triggers/missing", "GET", null).statusCode());
                HttpResponse<String> created = send(client, base + "/triggers", "POST", "{\"name\":\"echo\"}");
                assertEquals(201, created.statusCode(), created.body());
                String id = parse(created.body()).path("id").asText();
                String endpoint = base + "/triggers/" + id;
                assertEquals(409, send(client, endpoint + "/fire", "POST", "{}").statusCode());
                assertEquals(409, send(client, endpoint + "/enable", "POST", "{}").statusCode());
                assertEquals(200, send(client, endpoint + "/draft", "PUT", "{}").statusCode());
                assertEquals(400, send(client, endpoint + "/publish", "POST", "{}").statusCode());
                assertFalse(parse(send(client, endpoint, "GET", null).body()).hasNonNull("publishedRevision"));
                assertEquals(200, send(client, endpoint + "/draft", "PUT",
                        "{\"applicationName\":\"" + app + "\",\"executorName\":\"echo\","
                                + "\"dispatch\":{\"loadBalanceType\":\"APPOINT\"}}").statusCode());
                assertEquals(400, send(client, endpoint + "/publish", "POST", "{}").statusCode());
                assertEquals(200, send(client, endpoint + "/draft", "PUT",
                        "{\"applicationName\":\"" + app + "\",\"executorName\":\"echo\",\"parameters\":{\"ok\":true}}").statusCode());
                assertEquals(200, send(client, endpoint + "/publish", "POST", "{}").statusCode());
                assertEquals(409, send(client, endpoint + "/fire", "POST", "{}").statusCode());
                assertEquals(200, send(client, endpoint + "/enable", "POST", "{}").statusCode());
                HttpResponse<String> fired = send(client, endpoint + "/fire", "POST", "{}");
                assertEquals(202, fired.statusCode(), fired.body());
                String runId = parse(fired.body()).path("id").asText();
                String body;
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                do {
                    body = send(client, base + "/runs/" + runId, "GET", null).body();
                    if (parse(body).path("status").asText().equals("SUCCESS")) {
                        break;
                    }
                    Thread.sleep(20);
                } while (System.nanoTime() < deadline);
                var run = parse(body);
                assertEquals("SUCCESS", run.path("status").asText(), body);
                assertEquals(1, run.path("jobs").size());
                assertEquals(1, run.path("jobs").get(0).path("tasks").size());
                assertEquals(1, run.path("revision").asInt());
                var job = run.path("jobs").get(0);
                var task = job.path("tasks").get(0);
                assertEquals(runId, job.path("runId").asText());
                assertEquals(job.path("id").asText(), task.path("jobId").asText());
                assertEquals("SUCCESS", job.path("status").asText());
                assertEquals("SUCCESS", task.path("status").asText());
                assertTrue(parse(task.path("result").asText()).path("ok").asBoolean());
                assertEquals(200, send(client, endpoint + "/draft", "PUT",
                        "{\"applicationName\":\"" + app + "\",\"executorName\":\"echo\",\"parameters\":{\"ok\":false}}").statusCode());
                assertEquals(2, parse(send(client, endpoint + "/publish", "POST", "{}").body()).path("revision").asInt());
                assertEquals(1, parse(send(client, base + "/runs/" + runId, "GET", null).body()).path("revision").asInt());
                var keyed = HttpRequest.newBuilder(URI.create(endpoint + "/fire"))
                        .timeout(Duration.ofSeconds(5)).header("Idempotency-Key", "pool-test")
                        .POST(HttpRequest.BodyPublishers.noBody()).build();
                var pool = context.getBean(javax.sql.DataSource.class).unwrap(com.zaxxer.hikari.HikariDataSource.class);
                var held = new java.util.ArrayList<java.sql.Connection>();
                try {
                    // BrokerIdentityLock holds one physical connection for GET_LOCK
                    // until the broker closes. Occupy every other slot.
                    for (int i = 1; i < pool.getMaximumPoolSize(); i++) {
                        held.add(pool.getConnection());
                    }
                    assertEquals(pool.getMaximumPoolSize(), pool.getHikariPoolMXBean().getActiveConnections());
                    assertEquals(0, pool.getHikariPoolMXBean().getIdleConnections());
                    assertEquals(503, client.send(keyed, HttpResponse.BodyHandlers.ofString()).statusCode());
                } finally {
                    for (var connection : held) {
                        connection.close();
                    }
                }
                var query = HttpRequest.newBuilder(URI.create(base + "/manual-requests"))
                        .timeout(Duration.ofSeconds(5)).header("Idempotency-Key", "pool-test").GET().build();
                assertEquals(404, client.send(query, HttpResponse.BodyHandlers.ofString()).statusCode());
                var retry = client.send(keyed, HttpResponse.BodyHandlers.ofString());
                assertEquals(202, retry.statusCode(), retry.body());
                assertEquals(200, send(client, endpoint + "/disable", "POST", "{}").statusCode());
                assertEquals(409, send(client, endpoint + "/fire", "POST", "{}").statusCode());
                assertEquals(404, send(client, base + "/runs/missing", "GET", null).statusCode());
            }
        }
    }

    private static void awaitAllBuckets(ServletWebServerApplicationContext context)
            throws InterruptedException {
        var manager = context.getBean(dev.asteria.broker.cluster.BucketLeaseManager.class);
        var jdbc = new org.springframework.jdbc.core.JdbcTemplate(context.getBean(javax.sql.DataSource.class));
        int count = context.getBean(dev.asteria.server.BrokerProperties.class).getBucketCount();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        int ready = 0;
        while (System.nanoTime() < deadline) {
            ready = 0;
            for (int bucket = 0; bucket < count; bucket++) {
                if (manager.currentScope(bucket).isPresent()) {
                    ready++;
                }
            }
            if (ready == count) {
                return;
            }
            Thread.sleep(100);
        }
        var states = jdbc.queryForList("SELECT state, COUNT(*) AS count FROM ast_buckets GROUP BY state");
        assertEquals(count, ready, "Bucket admission incomplete; persisted states=" + states);
    }

    private HttpResponse<String> send(HttpClient client, String url, String method, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
