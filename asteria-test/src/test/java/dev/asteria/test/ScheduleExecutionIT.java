package dev.asteria.test;

import dev.asteria.common.json.Json;
import dev.asteria.remote.RpcServer;
import dev.asteria.server.BrokerApplication;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.RunData;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ScheduleExecutionIT {
    @Test
    void publishedFixedDelayScheduleCreatesAndCompletesRunOverNetty() throws Exception {
        String app = "schedule-" + UUID.randomUUID();
        String workerId = UUID.randomUUID().toString();
        SpringApplication application = new SpringApplication(BrokerApplication.class);
        try (IsolatedDatabase database = new IsolatedDatabase("p4_schedule_");
             var context = (ServletWebServerApplicationContext) application.run(
                "--server.port=0", "--logging.level.root=INFO", "--asteria.broker.rpc-port=0",
                "--asteria.broker.bucket-renew-interval=1s",
                "--asteria.broker.id=it-" + UUID.randomUUID(), "--spring.datasource.url=" + database.source().getUrl(),
                "--spring.datasource.username=" + System.getenv("ASTERIA_TEST_MYSQL_USER"),
                "--spring.datasource.password=" + System.getenv().getOrDefault("ASTERIA_TEST_MYSQL_PASSWORD", ""))) {
            awaitAllBuckets(context);
            JdbcTemplate jdbc = new JdbcTemplate(context.getBean(DataSource.class));
            String triggerId = null;
            try (WorkerRuntime worker = new WorkerRuntime(workerId, app, "localhost", 0, Map.of(),
                    new WorkerContext(new ExecutorRegistry(Map.of("echo", task -> task.setResult(task.getParameters()))), 1, 2),
                    List.of(context.getBean(RpcServer.class).address()), Duration.ofMillis(100), Duration.ofMillis(50),
                    Duration.ofSeconds(3))) {
                worker.start();
                long registrationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (worker.registeredBrokerCount() == 0 && System.nanoTime() < registrationDeadline) {
                    Thread.sleep(20);
                }
                assertEquals(1, worker.registeredBrokerCount());

                String base = "http://127.0.0.1:" + context.getWebServer().getPort() + "/api/v1";
                HttpClient client = HttpClient.newHttpClient();
                HttpResponse<String> created = send(client, base + "/triggers", "POST", "{\"name\":\"scheduled echo\"}");
                assertEquals(201, created.statusCode(), created.body());
                triggerId = Json.read(created.body(), com.fasterxml.jackson.databind.JsonNode.class)
                        .path("id").asText();
                String trigger = base + "/triggers/" + triggerId;
                String configuration = """
                        {"applicationName":"%s","executorName":"echo","parameters":{"value":"m6"},
                         "schedule":{"type":"FIXED_DELAY","intervalMillis":500,"initialDelayMillis":100}}
                        """.formatted(app);
                assertEquals(200, send(client, trigger + "/draft", "PUT", configuration).statusCode());
                assertEquals(200, send(client, trigger + "/publish", "POST", "{}").statusCode());
                assertEquals(200, send(client, trigger + "/enable", "POST", "{}").statusCode());

                long executionDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                RunData completed = null;
                while (System.nanoTime() < executionDeadline) {
                    List<String> ids = jdbc.query("SELECT id FROM ast_runs WHERE trigger_id=? ORDER BY created_at_ms DESC LIMIT 1",
                            (rs, index) -> rs.getString("id"), triggerId);
                    if (!ids.isEmpty()) {
                        RunData run = context.getBean(JdbcTaskStore.class).getRun(ids.get(0));
                        if ("SUCCESS".equals(run.getStatus())) {
                            completed = run;
                            break;
                        }
                    }
                    Thread.sleep(50);
                }
                assertNotNull(completed, "scheduled Run did not complete");
                assertEquals(1, completed.getRevision());
                assertNotNull(completed.getOccurrenceId());
                assertTrue(completed.getJobs().get(0).getTasks().get(0).getResult().contains("m6"));
                assertEquals("TRIGGERED", jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?",
                        String.class, completed.getOccurrenceId()));
                assertEquals(completed.getOccurrenceId(), jdbc.queryForObject("SELECT occurrence_id FROM ast_runs WHERE id=?",
                        String.class, completed.getId()));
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

    private static HttpResponse<String> send(HttpClient client, String url, String method, String body) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url));
        if (body == null) {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            request.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(body));
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

}
