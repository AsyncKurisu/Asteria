package dev.asteria.test;

import dev.asteria.common.json.Json;
import dev.asteria.remote.RpcServer;
import dev.asteria.server.BrokerApplication;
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

import static org.junit.jupiter.api.Assertions.*;

class WorkflowExecutionIT {
    @Test
    void publishedWorkflowAdvancesNodesOverNettyAndManualTriggerPinsRevision() throws Exception {
        String appName = "workflow-" + UUID.randomUUID();
        String workerId = UUID.randomUUID().toString();
        SpringApplication application = new SpringApplication(BrokerApplication.class);
        try (IsolatedDatabase database = new IsolatedDatabase("p4_workflow_");
             var context = (ServletWebServerApplicationContext) application.run(
                "--server.port=0", "--logging.level.root=INFO", "--asteria.broker.rpc-port=0",
                "--asteria.broker.bucket-renew-interval=1s",
                "--asteria.broker.id=it-" + UUID.randomUUID(), "--spring.datasource.url=" + database.source().getUrl(),
                "--spring.datasource.username=" + System.getenv("ASTERIA_TEST_MYSQL_USER"),
                "--spring.datasource.password=" + System.getenv().getOrDefault("ASTERIA_TEST_MYSQL_PASSWORD", ""))) {
            awaitAllBuckets(context);
            JdbcTemplate jdbc = new JdbcTemplate(context.getBean(DataSource.class));
            String base = "http://127.0.0.1:" + context.getWebServer().getPort() + "/api/v1";
            HttpClient http = HttpClient.newHttpClient();
            String workflowId = null;
            String triggerId = null;
            String scheduledTriggerId = null;
            try (WorkerRuntime worker = new WorkerRuntime(workerId, appName, "localhost", 0, Map.of(),
                    new WorkerContext(new ExecutorRegistry(Map.of("execute",
                            task -> task.setResult(task.getParameters()))), 1, 2),
                    List.of(context.getBean(RpcServer.class).address()), Duration.ofMillis(100),
                    Duration.ofMillis(50), Duration.ofSeconds(3))) {
                worker.start();
                long registrationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (worker.registeredBrokerCount() == 0 && System.nanoTime() < registrationDeadline) {
                    Thread.sleep(20);
                }
                assertEquals(1, worker.registeredBrokerCount());

                HttpResponse<String> createdWorkflow = send(http, base + "/workflows", "POST",
                        "{\"name\":\"workflow test\",\"description\":\"m9\"}");
                assertEquals(201, createdWorkflow.statusCode(), createdWorkflow.body());
                workflowId = Json.read(createdWorkflow.body(), com.fasterxml.jackson.databind.JsonNode.class)
                        .path("id").asText();
                String workflowEndpoint = base + "/workflows/" + workflowId;
                String graph = """
                        {"nodes":[
                          {"nodeKey":"start","type":"START"},
                          {"nodeKey":"first","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":1}}},
                          {"nodeKey":"second","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":2}}},
                          {"nodeKey":"end","type":"END"}],
                         "edges":[
                          {"sourceNodeKey":"start","targetNodeKey":"first"},
                          {"sourceNodeKey":"first","targetNodeKey":"second"},
                          {"sourceNodeKey":"second","targetNodeKey":"end"}]}
                        """.formatted(appName, appName);
                String invalidGraph = graph.replace("\"executorName\":\"execute\",", "");
                assertEquals(200, send(http, workflowEndpoint + "/draft", "PUT", invalidGraph).statusCode());
                assertEquals(400, send(http, workflowEndpoint + "/publish", "POST", "{}").statusCode(),
                        "Executor name is required when configuration is incomplete");
                assertEquals(200, send(http, workflowEndpoint + "/draft", "PUT", graph).statusCode());
                assertEquals(200, send(http, workflowEndpoint + "/publish", "POST", "{}").statusCode());

                HttpResponse<String> createdTrigger = send(http, base + "/triggers", "POST",
                        "{\"name\":\"workflow trigger\"}");
                triggerId = Json.read(createdTrigger.body(), com.fasterxml.jackson.databind.JsonNode.class)
                        .path("id").asText();
                String triggerEndpoint = base + "/triggers/" + triggerId;
                assertEquals(200, send(http, triggerEndpoint + "/draft", "PUT",
                        "{\"targetType\":\"WORKFLOW\",\"workflowId\":\"" + workflowId
                                + "\",\"workflowRevision\":1,\"schedule\":{\"type\":\"MANUAL\"}}").statusCode());
                assertEquals(200, send(http, triggerEndpoint + "/publish", "POST", "{}").statusCode());
                assertEquals(200, send(http, triggerEndpoint + "/enable", "POST", "{}").statusCode());
                HttpResponse<String> fired = send(http, triggerEndpoint + "/fire", "POST", "{}");
                assertEquals(202, fired.statusCode(), fired.body());
                String runId = Json.read(fired.body(), com.fasterxml.jackson.databind.JsonNode.class).path("id").asText();

                String runJson = null;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                do {
                    runJson = send(http, base + "/runs/" + runId, "GET", null).body();
                    if ("SUCCESS".equals(Json.read(runJson, com.fasterxml.jackson.databind.JsonNode.class)
                            .path("status").asText())) {
                        break;
                    }
                    Thread.sleep(30);
                } while (System.nanoTime() < deadline);

                var run = Json.read(runJson, com.fasterxml.jackson.databind.JsonNode.class);
                assertEquals("SUCCESS", run.path("status").asText(), runJson);
                assertEquals(workflowId, run.path("workflowId").asText());
                assertEquals(1, run.path("workflowRevision").asInt());
                assertEquals(4, run.path("jobs").size());
                assertEquals("SUCCESS", node(run, "first").path("tasks").get(0).path("status").asText());
                assertEquals("SUCCESS", node(run, "second").path("tasks").get(0).path("status").asText());
                assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_jobs WHERE run_id=? AND node_key='second'",
                        Integer.class, runId));
                var firstTask = node(run, "first").path("tasks").get(0);
                var secondTask = node(run, "second").path("tasks").get(0);
                assertNotEquals(firstTask.path("executionId").asText(), secondTask.path("executionId").asText());
                assertEquals(1, secondTask.path("currentAttemptNo").asInt());
                var attempts = new dev.asteria.storage.TaskAttemptRepository(context.getBean(DataSource.class));
                assertEquals(dev.asteria.storage.AttemptStatus.SUCCESS,
                        attempts.find(secondTask.path("id").asText(), 1).orElseThrow().getStatus());

                HttpResponse<String> createdScheduleTrigger = send(http, base + "/triggers", "POST",
                        "{\"name\":\"scheduled workflow trigger\"}");
                scheduledTriggerId = Json.read(createdScheduleTrigger.body(),
                        com.fasterxml.jackson.databind.JsonNode.class).path("id").asText();
                String scheduledEndpoint = base + "/triggers/" + scheduledTriggerId;
                assertEquals(200, send(http, scheduledEndpoint + "/draft", "PUT",
                        "{\"targetType\":\"WORKFLOW\",\"workflowId\":\"" + workflowId
                                + "\",\"workflowRevision\":1,\"schedule\":{\"type\":\"FIXED_RATE\","
                                + "\"intervalMillis\":500,\"initialDelayMillis\":100}}").statusCode());
                assertEquals(200, send(http, scheduledEndpoint + "/publish", "POST", "{}").statusCode());
                assertEquals(200, send(http, scheduledEndpoint + "/enable", "POST", "{}").statusCode());
                String scheduledRunId = null;
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (System.nanoTime() < deadline) {
                    var ids = jdbc.query("SELECT id FROM ast_runs WHERE trigger_id=? ORDER BY created_at_ms DESC LIMIT 1",
                            (rs, index) -> rs.getString(1), scheduledTriggerId);
                    if (!ids.isEmpty()) {
                        scheduledRunId = ids.get(0);
                        var scheduledRun = context.getBean(dev.asteria.storage.JdbcTaskStore.class)
                                .getRun(scheduledRunId);
                        if ("SUCCESS".equals(scheduledRun.getStatus())) {
                            assertNotNull(scheduledRun.getOccurrenceId());
                            assertEquals(1, scheduledRun.getWorkflowRevision());
                            break;
                        }
                    }
                    Thread.sleep(40);
                }
                assertNotNull(scheduledRunId, "Schedule did not create a Workflow Run");
                assertEquals("SUCCESS", context.getBean(dev.asteria.storage.JdbcTaskStore.class)
                        .getRun(scheduledRunId).getStatus());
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

    private static com.fasterxml.jackson.databind.JsonNode node(com.fasterxml.jackson.databind.JsonNode run, String key) {
        for (var job : run.path("jobs")) {
            if (key.equals(job.path("nodeKey").asText())) {
                return job;
            }
        }
        fail("Missing Workflow node Job: " + key);
        return null;
    }

    private static HttpResponse<String> send(HttpClient client, String url, String method, String body)
            throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
