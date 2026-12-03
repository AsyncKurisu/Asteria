package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** Real database, independent Broker JVMs and Workers connected to both Brokers. */
class MultiBrokerIT {
    @Test
    void workflowContinuesAfterDrainingAndDelayedRetryKeepsItsOwner() throws Exception {
        try (Fixture f = new Fixture()) {
            String workflow = f.json(f.a, "POST", "/workflows", Map.of("name", "draining DAG")).get("id").asText();
            String graph = """
                    {"nodes":[{"nodeKey":"start","type":"START"},
                    {"nodeKey":"one","type":"EXECUTOR","executor":{"applicationName":"m10","executorName":"execute","parameters":{}}},
                    {"nodeKey":"two","type":"EXECUTOR","executor":{"applicationName":"m10","executorName":"execute","parameters":{}}},
                    {"nodeKey":"end","type":"END"}],
                    "edges":[{"sourceNodeKey":"start","targetNodeKey":"one"},
                    {"sourceNodeKey":"one","targetNodeKey":"two"},
                    {"sourceNodeKey":"two","targetNodeKey":"end"}]}
                    """;
            f.json(f.a, "PUT", "/workflows/" + workflow + "/draft", Json.read(graph, JsonNode.class));
            f.json(f.a, "POST", "/workflows/" + workflow + "/publish", null);
            String trigger = f.trigger("A", "SINGLE", Map.of(), Map.of("targetType", "WORKFLOW",
                    "workflowId", workflow, "workflowRevision", 1));
            f.block = true;
            String run = f.fire(f.a, trigger);
            await(() -> f.calls.get() == 1, Duration.ofSeconds(10), () -> "First DAG node not started");
            int bucket = f.buckets.bucketFor(trigger);
            String transfer = f.transfer(bucket, "B");
            assertEquals("DRAINING", f.buckets.getBucket(bucket).getState());
            f.release.countDown();
            f.success(run);
            await(() -> f.buckets.getTransfer(transfer).getStatus().equals("COMPLETED"),
                    Duration.ofSeconds(10), () -> "DAG did not drain");
            assertEquals(2, f.calls.get());
            assertEquals("A", f.tasks.getRun(run).getBrokerId());
            assertEquals(4, f.tasks.getRun(run).getJobs().size());

            String retry = f.trigger("A", "SINGLE", Map.of("retry", true), Map.of("retry",
                    Map.of("maxRetry", 1, "retryIntervalMillis", 3000)));
            String retried = f.fire(f.a, retry);
            await(() -> f.tasks.getRun(retried).getJobs().get(0).getTasks().stream()
                    .anyMatch(task -> task.getStatus().equals("RETRY_WAIT")), Duration.ofSeconds(10),
                    () -> "Initial retry failure not persisted");
            int retryBucket = f.buckets.bucketFor(retry);
            String retryTransfer = f.transfer(retryBucket, "B");
            assertEquals("A", f.buckets.getBucket(retryBucket).getOwnerBrokerId());
            assertEquals("DRAINING", f.buckets.getBucket(retryBucket).getState());
            await(() -> f.tasks.getRun(retried).getStatus().equals("SUCCESS"), Duration.ofSeconds(15),
                    () -> Json.write(f.tasks.getRun(retried)));
            await(() -> f.buckets.getTransfer(retryTransfer).getStatus().equals("COMPLETED"),
                    Duration.ofSeconds(10), () -> "Retry did not drain");
            assertEquals(2, f.retryCalls.get());
            assertEquals("A", f.tasks.getRun(retried).getBrokerId());
            assertEquals(1, f.tasks.getRun(retried).getJobs().get(0).getTasks().size());
            assertEquals(1, f.tasks.getRun(retried).getJobs().get(0).getTasks().get(0).getRetryCount());
        }
    }

    @Test
    void waitingOccurrenceMovesOnceAndOfflineSourceNeverTransfersAutomatically() throws Exception {
        try (Fixture f = new Fixture()) {
            String trigger = f.trigger("A", "SINGLE", Map.of(), Map.of("schedule",
                    Map.of("type", "FIXED_RATE", "intervalMillis", 600000, "initialDelayMillis", 10000)));
            String schedule = f.jdbc.queryForObject("SELECT id FROM ast_schedules WHERE trigger_id=?", String.class, trigger);
            await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences WHERE schedule_id=?",
                    Integer.class, schedule) == 1, Duration.ofSeconds(5), () -> "Schedule owner did not generate its window");
            String occurrence = f.jdbc.queryForObject("SELECT id FROM ast_occurrences WHERE schedule_id=?", String.class, schedule);
            int bucket = f.buckets.bucketFor(occurrence);
            String target = f.buckets.getBucket(bucket).getOwnerBrokerId().equals("A") ? "B" : "A";
            assertEquals("WAITING", f.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
            String transfer = f.transfer(bucket, target);
            await(() -> f.buckets.getTransfer(transfer).getStatus().equals("COMPLETED"),
                    Duration.ofSeconds(4), () -> "WAITING occurrence incorrectly blocks transfer");
            String occurrenceId = occurrence;
            await(() -> f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=? AND status='SUCCESS'",
                    Integer.class, occurrenceId) == 1, Duration.ofSeconds(15), () -> f.a.logs() + f.b.logs());
            assertEquals(target, f.jdbc.queryForObject("SELECT broker_id FROM ast_runs WHERE occurrence_id=?", String.class, occurrence));
            assertEquals(1, f.calls.get());
            assertEquals("TRIGGERED", f.jdbc.queryForObject("SELECT status FROM ast_occurrences WHERE id=?", String.class, occurrence));
            int offlineBucket = f.buckets.buckets().stream().filter(value -> value.getOwnerBrokerId().equals("A"))
                    .findFirst().orElseThrow().getId();
            List<String> owners = f.owners();
            f.a.close();
            await(() -> f.buckets.brokers(java.time.Instant.now()).stream()
                    .anyMatch(value -> value.getId().equals("A") && value.getStatus().equals("OFFLINE")),
                    Duration.ofSeconds(15), () -> "Source did not become offline");
            assertEquals(409, f.request(f.b, "POST", "/bucket-transfers", Map.of("bucketId", offlineBucket,
                    "targetBrokerId", "B")).statusCode());
            assertEquals(owners, f.owners());
        }
    }

    @Test
    void ownersExecuteAndStableIdentitySurvivesDuplicateAndRestart() throws Exception {
        try (Fixture f = new Fixture()) {
            assertEquals(64, f.buckets.buckets().size());
            assertEquals(64, f.buckets.buckets().stream().map(bucket -> bucket.getId()).distinct().count());
            assertEquals(32, f.buckets.buckets().stream().filter(bucket -> bucket.getOwnerBrokerId().equals("A")).count());
            String a = f.trigger("A", "SINGLE");
            String b = f.trigger("B", "SINGLE");
            HttpResponse<String> rejected = f.request(f.b, "POST", "/triggers/" + a + "/fire", null);
            assertEquals(409, rejected.statusCode(), rejected.body());
            assertTrue(rejected.body().contains("A"));
            assertTrue(rejected.body().contains(f.a.address()));
            f.success(f.fire(f.a, a));
            f.success(f.fire(f.b, b));
            List<String> owners = f.owners();
            Broker duplicate = f.launch("A", freePort(), freePort());
            await(() -> !duplicate.process.isAlive(), Duration.ofSeconds(30), duplicate::logs);
            assertNotEquals(0, duplicate.process.exitValue());
            assertEquals(6, f.presences());
            assertEquals(200, f.request(f.a, "GET", "/health", null).statusCode());
            int http = f.a.http;
            int rpc = f.a.rpc;
            f.a.close();
            await(() -> f.workers.stream().allMatch(worker -> worker.registeredBrokerCount() == 1),
                    Duration.ofSeconds(10), () -> "Workers did not notice stopped A");
            assertEquals(owners, f.owners());
            f.a = f.launch("A", http, rpc);
            f.ready(f.a);
            f.registered();
            assertEquals(owners, f.owners());
            f.success(f.fire(f.a, a));
        }
    }

    @Test
    void broadcastDrainsBeforeTransferAndUnknownBlocksFurtherTransfer() throws Exception {
        try (Fixture f = new Fixture()) {
            String trigger = f.trigger("A", "BROADCAST");
            f.block = true;
            String run = f.fire(f.a, trigger);
            await(() -> f.calls.get() == 3, Duration.ofSeconds(15), () -> "Broadcast did not reach three Workers");
            int bucket = f.buckets.bucketFor(trigger);
            String transfer = f.transfer(bucket, "B");
            await(() -> f.buckets.getTransfer(transfer).getBlockedReason() != null,
                    Duration.ofSeconds(10), () -> "Expected in-flight drain blocker");
            assertEquals("A", f.buckets.getBucket(bucket).getOwnerBrokerId());
            assertEquals("DRAINING", f.buckets.getBucket(bucket).getState());
            assertEquals(409, f.request(f.a, "POST", "/triggers/" + trigger + "/fire", null).statusCode());
            f.release.countDown();
            f.success(run);
            await(() -> f.buckets.getTransfer(transfer).getStatus().equals("COMPLETED"),
                    Duration.ofSeconds(15), () -> "Transfer: " + f.buckets.getTransfer(transfer).getBlockedReason());
            assertEquals("B", f.buckets.getBucket(bucket).getOwnerBrokerId());
            assertEquals(3, f.calls.get());
            assertEquals(409, f.request(f.a, "POST", "/triggers/" + trigger + "/fire", null).statusCode());
            String stubborn = f.trigger("B", "SINGLE", Map.of("stubborn", true), Map.of("timeoutMillis", 200));
            String unknownRun = f.fire(f.b, stubborn);
            await(() -> f.tasks.getRun(unknownRun).getStatus().equals("UNKNOWN"),
                    Duration.ofSeconds(10), () -> Json.write(f.tasks.getRun(unknownRun)));
            int unknownBucket = f.buckets.bucketFor(stubborn);
            String blocked = f.transfer(unknownBucket, "A");
            await(() -> "UNKNOWN".equals(f.buckets.getTransfer(blocked).getBlockedReason()),
                    Duration.ofSeconds(10), () -> "UNKNOWN did not block handoff");
            assertEquals("B", f.buckets.getBucket(unknownBucket).getOwnerBrokerId());
            assertEquals("DRAINING", f.buckets.getTransfer(blocked).getStatus());
        }
    }

    private static int freePort() throws Exception {
        return ProcessPorts.allocate();
    }

    private static void await(BooleanSupplier condition, Duration timeout,
                              java.util.function.Supplier<String> diagnostic) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        fail(diagnostic.get());
    }

    private static final class Broker implements AutoCloseable {
        private final int http;
        private final int rpc;
        private final Process process;
        private final Path log;

        private Broker(int http, int rpc, Process process, Path log) {
            this.http = http;
            this.rpc = rpc;
            this.process = process;
            this.log = log;
        }

        private String address() {
            return "http://127.0.0.1:" + http;
        }

        private String logs() {
            try {
                return log + "\n" + Files.readString(log);
            } catch (Exception error) {
                return error.toString();
            }
        }

        @Override
        public void close() throws Exception {
            process.destroy();
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                assertTrue(process.waitFor(10, TimeUnit.SECONDS), logs());
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final String schema = "asteria_m10_" + UUID.randomUUID().toString().replace("-", "");
        private final String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        private final String password = System.getenv().getOrDefault("ASTERIA_TEST_MYSQL_PASSWORD", "");
        private final JdbcTemplate admin;
        private final String url;
        private final JdbcTemplate jdbc;
        private final JdbcBucketStore buckets;
        private final JdbcTaskStore tasks;
        private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        private final List<Broker> children = new ArrayList<>();
        private final List<WorkerRuntime> workers = new ArrayList<>();
        private final AtomicInteger calls = new AtomicInteger();
        private final AtomicInteger retryCalls = new AtomicInteger();
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch stubbornRelease = new CountDownLatch(1);
        private volatile boolean block;
        private Broker a;
        private Broker b;

        private Fixture() throws Exception {
            String configured = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(configured, "integration requires ASTERIA_TEST_MYSQL_URL");
            assertFalse(configured.isBlank(), "integration requires nonblank ASTERIA_TEST_MYSQL_URL");
            assertNotNull(user, "integration requires ASTERIA_TEST_MYSQL_USER");
            assertFalse(user.isBlank(), "integration requires nonblank ASTERIA_TEST_MYSQL_USER");
            int query = configured.indexOf('?');
            String options = query < 0 ? "" : configured.substring(query);
            String base = query < 0 ? configured : configured.substring(0, query);
            base = base.substring(0, base.lastIndexOf('/') + 1);
            admin = new JdbcTemplate(new DriverManagerDataSource(base + options, user, password));
            admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
            url = base + schema + options;
            DriverManagerDataSource source = new DriverManagerDataSource(url, user, password);
            jdbc = new JdbcTemplate(source);
            buckets = new JdbcBucketStore(source);
            tasks = new JdbcTaskStore(source, "A");
            try {
                a = launch("A", freePort(), freePort());
                b = launch("B", freePort(), freePort());
                ready(a);
                ready(b);
                awaitStartupBuckets();
                for (int index = 0; index < 3; index++) {
                    WorkerContext context = new WorkerContext(new ExecutorRegistry(Map.of("execute", task -> {
                        calls.incrementAndGet();
                        if (task.getParameters().path("retry").asBoolean() && retryCalls.incrementAndGet() == 1) {
                            throw new IllegalStateException("expected first execution failure");
                        }
                        if (task.getParameters().path("stubborn").asBoolean()) {
                            boolean exited = false;
                            while (!exited) {
                                try {
                                    exited = stubbornRelease.await(30, TimeUnit.SECONDS);
                                } catch (InterruptedException ignored) {
                                    // Simulates business work that cannot confirm cancellation.
                                }
                            }
                        }
                        if (block) {
                            assertTrue(release.await(30, TimeUnit.SECONDS));
                        }
                        task.setResult(Json.tree("done"));
                    })), 2, 4);
                    WorkerRuntime worker = new WorkerRuntime("m10-worker-" + index, "m10", "localhost", 0, Map.of(),
                            context, List.of(new InetSocketAddress("127.0.0.1", a.rpc), new InetSocketAddress("127.0.0.1", b.rpc)),
                            Duration.ofSeconds(1), Duration.ofMillis(100), Duration.ofSeconds(3));
                    workers.add(worker);
                    worker.start();
                }
                registered();
            } catch (Exception | AssertionError failure) {
                close();
                throw failure;
            }
        }

        private void awaitStartupBuckets() throws Exception {
            long started = System.nanoTime();
            long[] nextSample = {started};
            List<Map<String, Object>> samples = new ArrayList<>();
            try {
                await(() -> {
                    Integer active = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets WHERE state='ACTIVE' "
                                    + "AND owner_instance_id IS NOT NULL AND lease_expire_at_ms>"
                                    + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Integer.class);
                    long current = System.nanoTime();
                    if (current >= nextSample[0] || active != null && active == 64) {
                        samples.add(Map.of("elapsedMillis", Duration.ofNanos(current - started).toMillis(),
                                "activeLeases", active == null ? -1 : active,
                                "dbNow", jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class),
                                "states", jdbc.queryForList("SELECT owner_broker_id,owner_instance_id,state,COUNT(*) AS bucket_count "
                                        + "FROM ast_buckets GROUP BY owner_broker_id,owner_instance_id,state ORDER BY owner_broker_id,state")));
                        nextSample[0] = current + Duration.ofSeconds(1).toNanos();
                    }
                    return active != null && active == 64;
                }, Duration.ofSeconds(45), () -> a.logs() + b.logs());
            } catch (Exception | AssertionError failure) {
                try {
                    recordStartupBuckets("FAILURE", samples, started);
                } catch (Exception | AssertionError diagnosticFailure) {
                    failure.addSuppressed(diagnosticFailure);
                }
                throw failure;
            }
            recordStartupBuckets("SUCCESS", samples, started);
        }

        private void recordStartupBuckets(String outcome, List<Map<String, Object>> samples, long started) throws Exception {
            Map<String, Object> snapshot = new java.util.LinkedHashMap<>();
            snapshot.put("schema", schema);
            snapshot.put("phase", "ALL_BUCKETS_ACTIVE_BEFORE_WORKER_START");
            snapshot.put("outcome", outcome);
            snapshot.put("awaitMillis", Duration.ofNanos(System.nanoTime() - started).toMillis());
            snapshot.put("settings", Map.of("bucketLeaseMillis", 9000, "bucketRenewIntervalMillis", 3000,
                    "bucketRenewBatchSize", "production default; not overridden", "startupTimeoutMillis", 45000));
            snapshot.put("samples", samples);
            snapshot.put("dbNow", jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class));
            snapshot.put("buckets", jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
            snapshot.put("members", jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id"));
            snapshot.put("workerCount", workers.size());
            snapshot.put("children", children.stream().map(child -> Map.of("pid", child.process.pid(),
                    "alive", child.process.isAlive(), "log", child.log.toString())).toList());
            Files.writeString(Path.of("target", schema + "-startup.json"), Json.write(snapshot));
        }

        private Broker launch(String id, int http, int rpc) throws Exception {
            Path log = Path.of("target", schema + "-" + id + "-" + children.size() + ".log").toAbsolutePath();
            Files.createDirectories(log.getParent());
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            ProcessBuilder builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", classpath, "dev.asteria.server.BrokerApplication", "--server.port=" + http,
                    "--asteria.broker.id=" + id, "--asteria.broker.rpc-port=" + rpc,
                    "--asteria.broker.initial-broker-ids=A,B", "--asteria.broker.bucket-count=64",
                    "--asteria.broker.failover-enabled=false",
                    "--asteria.broker.rebalance-enabled=false",
                    "--asteria.broker.stop-confirmation-timeout=500ms",
                    "--asteria.broker.bucket-lease-duration=9s", "--asteria.broker.bucket-renew-interval=3s",
                    "--asteria.broker.http-address=http://127.0.0.1:" + http,
                    "--spring.datasource.url=" + url, "--spring.datasource.username=" + user,
                    "--spring.datasource.password=" + password);
            Broker broker = new Broker(http, rpc, builder.redirectErrorStream(true).redirectOutput(log.toFile()).start(), log);
            children.add(broker);
            return broker;
        }

        private void ready(Broker broker) throws Exception {
            await(() -> {
                assertTrue(broker.process.isAlive(), broker.logs());
                try {
                    return request(broker, "GET", "/health", null).statusCode() == 200;
                } catch (Exception ignored) {
                    return false;
                }
            }, Duration.ofSeconds(45), broker::logs);
        }

        private void registered() throws Exception {
            await(() -> workers.stream().allMatch(worker -> worker.registeredBrokerCount() == 2) && presences() == 6,
                    Duration.ofSeconds(15), () -> a.logs() + b.logs());
        }

        private int presences() {
            return jdbc.queryForObject("SELECT COUNT(*) FROM ast_worker_presence WHERE online=TRUE", Integer.class);
        }

        private List<String> owners() {
            return buckets.buckets().stream().map(bucket -> bucket.getOwnerBrokerId()).toList();
        }

        private HttpResponse<String> request(Broker broker, String method, String path, Object body) throws Exception {
            return client.send(HttpRequest.newBuilder(URI.create(broker.address() + "/api/v1" + path))
                    .timeout(Duration.ofSeconds(3)).header("Content-Type", "application/json")
                    .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                            : HttpRequest.BodyPublishers.ofString(Json.write(body))).build(), HttpResponse.BodyHandlers.ofString());
        }

        private JsonNode json(Broker broker, String method, String path, Object body) throws Exception {
            HttpResponse<String> response = request(broker, method, path, body);
            assertTrue(response.statusCode() >= 200 && response.statusCode() < 300, response.body());
            return Json.read(response.body(), JsonNode.class);
        }

        private String trigger(String owner, String mode) throws Exception {
            return trigger(owner, mode, Map.of(), Map.of());
        }

        private String trigger(String owner, String mode, Map<String, Object> parameters,
                               Map<String, Object> extra) throws Exception {
            String id;
            do {
                id = json(a, "POST", "/triggers", Map.of("name", UUID.randomUUID().toString())).get("id").asText();
            } while (!buckets.getBucket(buckets.bucketFor(id)).getOwnerBrokerId().equals(owner));
            Map<String, Object> configuration = new java.util.HashMap<>(extra);
            configuration.put("applicationName", "m10");
            configuration.put("executorName", "execute");
            configuration.put("parameters", parameters);
            configuration.put("executionMode", mode);
            Broker ownerBroker = "A".equals(owner) ? a : b;
            json(ownerBroker, "PUT", "/triggers/" + id + "/draft", configuration);
            json(ownerBroker, "POST", "/triggers/" + id + "/publish", null);
            json(ownerBroker, "POST", "/triggers/" + id + "/enable", null);
            return id;
        }

        private String fire(Broker broker, String trigger) throws Exception {
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            HttpResponse<String> response;
            do {
                response = request(broker, "POST", "/triggers/" + trigger + "/fire", null);
                if (response.statusCode() != 409) {
                    assertTrue(response.statusCode() >= 200 && response.statusCode() < 300, response.body());
                    return Json.read(response.body(), JsonNode.class).get("id").asText();
                }
                Thread.sleep(100);
            } while (System.nanoTime() < deadline);
            fail("Bucket did not become available: " + response.body());
            return null;
        }

        private void success(String run) throws Exception {
            await(() -> tasks.getRun(run).getStatus().equals("SUCCESS"), Duration.ofSeconds(15),
                    () -> Json.write(tasks.getRun(run)) + a.logs() + b.logs());
            tasks.getRun(run).getJobs().forEach(job -> {
                assertEquals("SUCCESS", job.getStatus());
                job.getTasks().forEach(task -> assertEquals("SUCCESS", task.getStatus()));
            });
        }

        private String transfer(int bucket, String target) throws Exception {
            Broker owner = "A".equals(buckets.getBucket(bucket).getOwnerBrokerId()) ? a : b;
            return json(owner, "POST", "/bucket-transfers", Map.of("bucketId", bucket, "targetBrokerId", target)).get("id").asText();
        }

        @Override
        public void close() throws Exception {
            release.countDown();
            stubbornRelease.countDown();
            for (WorkerRuntime worker : workers) {
                worker.close();
            }
            for (Broker broker : children) {
                broker.close();
            }
            admin.execute("DROP DATABASE " + schema);
        }
    }
}
