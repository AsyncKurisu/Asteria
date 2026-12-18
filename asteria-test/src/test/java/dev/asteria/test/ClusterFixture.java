package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.JobData;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

import static dev.asteria.test.Phase1E2ETest.*;

final class ClusterFixture implements AutoCloseable {
    @FunctionalInterface
    interface Check {
        boolean ready() throws Exception;
    }

    static final class Child implements AutoCloseable {
        final String id;
        final int http;
        final int rpc;
        final int control;
        final int debugPort;
        final Process process;
        final Path log;

        Child(String id, int http, int rpc, int control, int debugPort, Process process, Path log) {
            this.id = id;
            this.http = http;
            this.rpc = rpc;
            this.control = control;
            this.debugPort = debugPort;
            this.process = process;
            this.log = log;
        }

        String address() {
            return "http://127.0.0.1:" + http;
        }

        String logs() {
            try {
                String content = Files.readString(log);
                return log + "\n" + content.substring(Math.max(0, content.length() - 12000));
            } catch (Exception failure) {
                return failure.toString();
            }
        }

        @Override
        public void close() throws Exception {
            process.destroy();
            if (!process.waitFor(12, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                assertTrue(process.waitFor(10, TimeUnit.SECONDS), logs());
            }
            assertFalse(process.isAlive(), logs());
        }
    }


    final String schema = "asteria_m11_" + UUID.randomUUID().toString().replace("-", "");
    final String user;
    final String password;
    final JdbcTemplate admin;
    final String url;
    final JdbcTemplate jdbc;
    final JdbcBucketStore buckets;
    final JdbcTaskStore store;
    final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    final List<Child> children = new ArrayList<>();
    final List<Child> workers = new ArrayList<>();
    final Path evidence;
    Child a;
    Child b;
    Child c;
    Child d;
    boolean schemaCreated;
    final boolean faults;
    final long workerRequestTimeoutMillis;
    final long brokerRequestTimeoutMillis;
    final Duration executionLease;
    final int bucketRenewBatchSize;
    final int brokerCount;
    final boolean failover;
    private final boolean admissionEnabled;
    private final int workerConcurrency;
    private final Duration capacityDelay;
    private final Integer maxDelayedTasks;
    private final Integer maxDelayCount;
    final RebalanceSettings rebalance;
    final Map<String, int[]> reservedEndpoints = new java.util.LinkedHashMap<>();
    final Map<String, Map<String, FrameFaultProxy>> proxies = new HashMap<>();
    final List<JvmPause> pauses = new ArrayList<>();
    final Map<String, DatabaseTcpProxy> databaseProxies = new HashMap<>();
    final Map<String, String> brokerDatabaseUrls = new HashMap<>();
    final boolean captureDatabaseDiagnostics;
    BrokerHaMetrics haMetrics;
    private final String observationMode;
    final Map<String, Integer> scrapePorts = new HashMap<>();

    static ClusterFixture metrics(String mode) throws Exception {
        return new ClusterFixture(false, 3000, 3000, Duration.ofSeconds(30), 1, false, 64, null, null,
                true, 2, null, 4096, null, mode);
    }

    /** Explicit test source override; observer connections always use its direct endpoint. */
    static final class DatabaseOptions {
        final String url;
        final String user;
        final String password;
        final java.util.Set<String> proxiedBrokers;

        DatabaseOptions(String url, String user, String password, java.util.Set<String> proxiedBrokers) {
            this.url = java.util.Objects.requireNonNull(url);
            this.user = java.util.Objects.requireNonNull(user);
            this.password = java.util.Objects.requireNonNull(password);
            this.proxiedBrokers = java.util.Set.copyOf(proxiedBrokers);
        }

        // Each JUnit class worker needs a distinct server because GET_LOCK spans schemas.
        private static final java.util.concurrent.atomic.AtomicInteger NEXT = new java.util.concurrent.atomic.AtomicInteger();
        private static final ThreadLocal<Integer> SLOT = ThreadLocal.withInitial(NEXT::incrementAndGet);

        static DatabaseOptions environment(java.util.Set<String> proxiedBrokers) {
            String prefix = "ASTERIA_TEST_MYSQL_";
            if (Boolean.getBoolean("asteria.test.isolateClassWorkers")) {
                prefix += SLOT.get() + "_";
            }
            return new DatabaseOptions(System.getenv(prefix + "URL"), System.getenv(prefix + "USER"),
                    System.getenv().getOrDefault(prefix + "PASSWORD", ""), proxiedBrokers);
        }
    }

    ClusterFixture(int brokerCount, Duration executionLease, DatabaseOptions database) throws Exception {
        this(true, 3000, 3000, executionLease, brokerCount, true, 64, null, database);
    }


    /** Timing overrides belong only to the disposable multi-process M5 scenarios. */
    static final class RebalanceSettings {
        long requestTimeoutMillis = 3000;
        long drainTimeoutMillis = 30000;
        int maxAttempts = 3;
        long retryDelayMillis = 300;
        long coordinatorLeaseMillis = 6000;
        Duration executionLease = Duration.ofSeconds(15);
    }

    static ClusterFixture expandingRebalance(RebalanceSettings settings) throws Exception {
        return new ClusterFixture(true, 3000, settings.requestTimeoutMillis, settings.executionLease,
                4, true, 64, settings);
    }

    ClusterFixture() throws Exception {
        this(false);
    }

    ClusterFixture(boolean faults) throws Exception {
        this(faults, faults ? 300 : 3000);
    }

    ClusterFixture(boolean faults, long workerRequestTimeoutMillis) throws Exception {
        this(faults, workerRequestTimeoutMillis, Duration.ofSeconds(3));
    }

    ClusterFixture(boolean faults, Duration executionLease) throws Exception {
        this(faults, faults ? 300 : 3000, executionLease);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, Duration executionLease) throws Exception {
        this(faults, workerRequestTimeoutMillis, executionLease, 2, false);
    }

    /** HA scenarios retain production's enabled failover default and use real three-way connections. */
    ClusterFixture(int brokerCount) throws Exception {
        this(true, 3000, Duration.ofSeconds(3), brokerCount, true);
    }

    /** Keeps an original Worker execution lease valid across an actual Broker ownership takeover. */
    ClusterFixture(int brokerCount, Duration executionLease) throws Exception {
        this(true, 3000, executionLease, brokerCount, true);
    }

    /** Selects a bounded control batch for recovery scenarios without changing the renewal interval. */
    ClusterFixture(int brokerCount, Duration executionLease, int bucketRenewBatchSize) throws Exception {
        this(true, 3000, executionLease, brokerCount, true, bucketRenewBatchSize);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, Duration executionLease,
                           int brokerCount, boolean failover) throws Exception {
        this(faults, workerRequestTimeoutMillis, executionLease, brokerCount, failover, 64);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, Duration executionLease,
                           int brokerCount, boolean failover, int bucketRenewBatchSize) throws Exception {
        this(faults, workerRequestTimeoutMillis, 300, executionLease, brokerCount, failover, bucketRenewBatchSize);
    }

    /** Gives the positive fixed-owner restart case its own finite handshake and renewal budgets. */
    ClusterFixture(long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                   Duration executionLease, int bucketRenewBatchSize) throws Exception {
        this(true, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease, 2, false,
                bucketRenewBatchSize);
    }

    ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize) throws Exception {
        this(faults, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease,
                brokerCount, failover, bucketRenewBatchSize, null);
    }

    /** Preserves the original capacity-filter assertions in the historical execution regression suite. */
    static ClusterFixture legacyExecutionRegression() throws Exception {
        return new ClusterFixture(true, 3000, 3000, Duration.ofSeconds(3), 2, false, 64, null, null, false);
    }

    /** Leaves room for two gated Broadcast runs while exercising default Broker admission. */
    static ClusterFixture boundedRunAdoption() throws Exception {
        return new ClusterFixture(true, 3000, 300, Duration.ofSeconds(3), 3, true, 8, null, null, true, 2);
    }

    /** Leaves time to observe the persisted due time under the next Bucket owner. */
    static ClusterFixture delayedRecovery(boolean failover) throws Exception {
        return new ClusterFixture(true, 3000, 3000, Duration.ofSeconds(60), 2, failover, 8,
                null, null, true, 1, Duration.ofSeconds(45), 64);
    }

    /** Gives a queue-full proof enough time to observe its persisted dispatch deadline. */
    static ClusterFixture workerBackpressure(Duration executionLease, long requestTimeoutMillis,
                                             Integer maxDelayCount) throws Exception {
        return new ClusterFixture(true, 3000, requestTimeoutMillis, executionLease, 2, false, 64,
                null, null, true, 1, Duration.ofSeconds(1), null, maxDelayCount);
    }

    /** Identical resources and scheduler settings for both sides of the capacity experiment. */
    static ClusterFixture capacityGovernance(boolean admissionEnabled) throws Exception {
        return new ClusterFixture(false, 3000, 3000, Duration.ofSeconds(30), 2, false, 64,
                null, null, admissionEnabled, 2, null, 64);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize, RebalanceSettings rebalance) throws Exception {
        this(faults, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease,
                brokerCount, failover, bucketRenewBatchSize, rebalance, null);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize, RebalanceSettings rebalance, DatabaseOptions database) throws Exception {
        this(faults, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease,
                brokerCount, failover, bucketRenewBatchSize, rebalance, database, true);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize, RebalanceSettings rebalance, DatabaseOptions database,
                           boolean admissionEnabled) throws Exception {
        this(faults, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease, brokerCount, failover,
                bucketRenewBatchSize, rebalance, database, admissionEnabled, 1);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize, RebalanceSettings rebalance, DatabaseOptions database,
                           boolean admissionEnabled, int workerConcurrency) throws Exception {
        this(faults, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease, brokerCount, failover,
                bucketRenewBatchSize, rebalance, database, admissionEnabled, workerConcurrency, null, null);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize, RebalanceSettings rebalance, DatabaseOptions database,
                           boolean admissionEnabled, int workerConcurrency, Duration capacityDelay,
                           Integer maxDelayedTasks) throws Exception {
        this(faults, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease, brokerCount, failover,
                bucketRenewBatchSize, rebalance, database, admissionEnabled, workerConcurrency, capacityDelay,
                maxDelayedTasks, null);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize, RebalanceSettings rebalance, DatabaseOptions database,
                           boolean admissionEnabled, int workerConcurrency, Duration capacityDelay,
                           Integer maxDelayedTasks, Integer maxDelayCount) throws Exception {
        this(faults, workerRequestTimeoutMillis, brokerRequestTimeoutMillis, executionLease, brokerCount, failover,
                bucketRenewBatchSize, rebalance, database, admissionEnabled, workerConcurrency, capacityDelay,
                maxDelayedTasks, maxDelayCount, null);
    }

    private ClusterFixture(boolean faults, long workerRequestTimeoutMillis, long brokerRequestTimeoutMillis,
                           Duration executionLease, int brokerCount, boolean failover,
                           int bucketRenewBatchSize, RebalanceSettings rebalance, DatabaseOptions database,
                           boolean admissionEnabled, int workerConcurrency, Duration capacityDelay,
                           Integer maxDelayedTasks, Integer maxDelayCount, String observationMode) throws Exception {
        this.observationMode = observationMode;
        this.faults = faults;
        this.captureDatabaseDiagnostics = database != null;
        this.admissionEnabled = admissionEnabled;
        this.workerConcurrency = workerConcurrency;
        this.capacityDelay = capacityDelay;
        this.maxDelayedTasks = maxDelayedTasks;
        this.maxDelayCount = maxDelayCount;
        this.rebalance = rebalance;
        this.brokerCount = brokerCount;
        this.failover = failover;
        assertTrue(bucketRenewBatchSize > 0);
        this.bucketRenewBatchSize = bucketRenewBatchSize;
        assertTrue(observationMode != null && brokerCount == 1 || brokerCount == 2
                || brokerCount == 3 || rebalance != null && brokerCount == 4);
        assertTrue(workerRequestTimeoutMillis > 0);
        this.workerRequestTimeoutMillis = workerRequestTimeoutMillis;
        assertTrue(brokerRequestTimeoutMillis > 0);
        this.brokerRequestTimeoutMillis = brokerRequestTimeoutMillis;
        this.executionLease = java.util.Objects.requireNonNull(executionLease);
        assertTrue(executionLease.toMillis() > 0);
        DatabaseOptions sourceOptions = database == null ? DatabaseOptions.environment(java.util.Set.of()) : database;
        String configured = sourceOptions.url;
        user = sourceOptions.user;
        password = sourceOptions.password;
        assertNotNull(configured, "e2e requires ASTERIA_TEST_MYSQL_URL");
        assertFalse(configured.isBlank(), "e2e requires a nonblank MySQL URL");
        assertNotNull(user, "e2e requires ASTERIA_TEST_MYSQL_USER");
        assertFalse(user.isBlank(), "e2e requires a nonblank MySQL user");
        int query = configured.indexOf('?');
        String options = query < 0 ? "" : configured.substring(query);
        String base = query < 0 ? configured : configured.substring(0, query);
        base = base.substring(0, base.lastIndexOf('/') + 1);
        admin = new JdbcTemplate(new DriverManagerDataSource(base + options, user, password));
        url = base + schema + options;
        evidence = Path.of("target", "e2e", schema, "evidence.jsonl").toAbsolutePath();
        try {
            admin.execute("CREATE DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
            schemaCreated = true;
            DriverManagerDataSource source = new DriverManagerDataSource(url, user, password);
            jdbc = new JdbcTemplate(source);
            buckets = new JdbcBucketStore(source);
            store = new JdbcTaskStore(source, "A");
            Files.createDirectories(evidence.getParent());
            for (String id : brokerIds()) {
                reservedEndpoints.put(id, new int[] {port(), port()});
                if (database != null && database.proxiedBrokers.contains(id)) {
                    URI endpoint = URI.create(configured.substring("jdbc:".length()));
                    if (!java.util.Set.of("127.0.0.1", "localhost").contains(endpoint.getHost())
                            || endpoint.getPort() <= 0) {
                        throw new IllegalArgumentException("Datasource fault proxy requires an explicit loopback port");
                    }
                    DatabaseTcpProxy proxy = new DatabaseTcpProxy(endpoint.getPort());
                    databaseProxies.put(id, proxy);
                    String queryOptions = options.isEmpty() ? "?" : options + "&";
                    brokerDatabaseUrls.put(id, "jdbc:mysql://127.0.0.1:" + proxy.getPort() + "/" + schema
                            + queryOptions + "connectTimeout=1000&socketTimeout=2000");
                }
            }
            a = launchBroker("A", reservedEndpoints.get("A")[0], reservedEndpoints.get("A")[1]);
            // Fault datasources deliberately use short socket timeouts. Finish initial Flyway DDL
            // before the second connection waits on its migration lock, prior to fault injection.
            if (database != null) {
                ready(a);
            }
            if (brokerCount > 1) {
                b = launchBroker("B", reservedEndpoints.get("B")[0], reservedEndpoints.get("B")[1]);
            }
            if (database == null) {
                ready(a);
            }
            if (brokerCount > 1) {
                ready(b);
            }
            if (brokerCount == 3) {
                c = launchBroker("C", reservedEndpoints.get("C")[0], reservedEndpoints.get("C")[1]);
                ready(c);
            }
            for (String id : List.of("worker-A", "worker-B", "worker-C")) {
                int control = port();
                if (faults) {
                    Map<String, FrameFaultProxy> endpoints = new HashMap<>();
                    proxies.put(id, endpoints);
                    for (String broker : brokerIds()) {
                        endpoints.put(broker, new FrameFaultProxy(reservedEndpoints.get(broker)[1]));
                    }
                }
                Child child = launch(id, 0, 0, control, "dev.asteria.test.WorkerProcess", workerArguments(id, control, 100));
                workers.add(child);
            }
            registered();
            awaitStartupBuckets();
            if (faults) {
                recordTopology();
            }
        } catch (Exception | AssertionError failure) {
            try {
                close();
            } catch (Exception | AssertionError cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private void awaitStartupBuckets() throws Exception {
        List<Map<String, Object>> samples = new ArrayList<>();
        long started = System.nanoTime();
        long[] nextSample = {started};
        try {
            await(() -> {
                Integer active = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets b "
                        + "JOIN ast_brokers m ON m.id=b.owner_broker_id AND m.instance_id=b.owner_instance_id "
                        + "WHERE b.state='ACTIVE' AND m.status='ONLINE' AND b.lease_expire_at_ms>"
                        + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Integer.class);
                long current = System.nanoTime();
                if (current >= nextSample[0] || active != null && active == 64) {
                    samples.add(Map.of("elapsedMillis", Duration.ofNanos(current - started).toMillis(),
                            "activeCurrentInstanceLeases", active == null ? -1 : active,
                            "dbNow", jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class),
                            "states", jdbc.queryForList("SELECT owner_broker_id,owner_instance_id,state,COUNT(*) AS bucket_count "
                                    + "FROM ast_buckets GROUP BY owner_broker_id,owner_instance_id,state ORDER BY owner_broker_id,state")));
                    nextSample[0] = current + Duration.ofSeconds(1).toNanos();
                }
                return active != null && active == 64;
            }, "All 64 Buckets must have an ACTIVE current-instance lease before the scenario");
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
        snapshot.put("outcome", outcome);
        snapshot.put("awaitMillis", Duration.ofNanos(System.nanoTime() - started).toMillis());
        snapshot.put("settings", Map.of("bucketRenewBatchSize", bucketRenewBatchSize,
                "bucketLeaseMillis", 9000, "bucketRenewIntervalMillis", 1000,
                "workerRequestTimeoutMillis", workerRequestTimeoutMillis,
                "brokerRequestTimeoutMillis", brokerRequestTimeoutMillis,
                "executionLeaseMillis", executionLease.toMillis(), "failover", failover,
                "rebalance", rebalance != null));
        snapshot.put("samples", samples);
        snapshot.put("dbNow", jdbc.queryForObject("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class));
        snapshot.put("buckets", jdbc.queryForList("SELECT * FROM ast_buckets ORDER BY id"));
        snapshot.put("members", jdbc.queryForList("SELECT * FROM ast_brokers ORDER BY id"));
        snapshot.put("workerPresence", jdbc.queryForList("SELECT * FROM ast_worker_presence ORDER BY worker_id,broker_id"));
        snapshot.put("children", children.stream().map(child -> Map.of("id", child.id,
                "pid", child.process.pid(), "alive", child.process.isAlive())).toList());
        Files.writeString(evidence.getParent().resolve("startup-bucket-readiness.json"), Json.write(snapshot), StandardCharsets.UTF_8);
    }

    void recordTopology() throws Exception {
        long liveCount = children.stream().filter(child -> child.process.isAlive()).count();
        assertEquals(liveBrokerCount() + 3, liveCount);
        assertEquals(java.util.Set.of("A", "B"), java.util.Set.of(a.id, b.id));
        assertEquals(java.util.Set.of("worker-A", "worker-B", "worker-C"),
                workers.stream().map(worker -> worker.id).collect(java.util.stream.Collectors.toSet()));
        assertEquals(3, workers.size());
        java.util.Set<Long> pids = new java.util.HashSet<>();
        List<Map<String, Object>> topology = new ArrayList<>();
        for (Child child : children) {
            if (!child.process.isAlive()) {
                continue;
            }
            assertTrue(child.process.isAlive(), child.logs());
            assertNotEquals(ProcessHandle.current().pid(), child.process.pid());
            assertTrue(pids.add(child.process.pid()), "Each child must have a distinct PID");
            assertTrue(child.debugPort > 0);
            boolean worker = workers.contains(child);
            if (worker) {
                assertEquals(child.process.pid(), control(child, Map.of("command", "status")).path("pid").asLong());
            }
            topology.add(Map.of("id", child.id, "role", worker ? "WORKER" : "BROKER",
                    "pid", child.process.pid(), "debugHost", "127.0.0.1", "debugPort", child.debugPort,
                    "controlPort", child.control, "rpcPort", child.rpc));
        }
        evidence("live JVM topology", Map.of("children", topology, "parentPid", ProcessHandle.current().pid(),
                "bootstrap", rebalance == null ? brokerIds() : List.of("A", "B"),
                "configuredEndpoints", reservedEndpoints));
    }

    static int port() throws Exception {
        return ProcessPorts.allocate();
    }

    Child launchBroker(String id, int web, int rpc) throws Exception {
        return launchBroker(id, web, rpc, admissionEnabled);
    }

    private Child launchBroker(String id, int web, int rpc, boolean enableAdmission) throws Exception {
        List<String> arguments = new ArrayList<>(List.of(
                "--server.port=" + web, "--asteria.broker.id=" + id, "--asteria.broker.rpc-port=" + rpc,
                "--asteria.broker.initial-broker-ids=" + String.join(",", rebalance == null ? brokerIds() : List.of("A", "B")), "--asteria.broker.bucket-count=64",
                "--asteria.broker.lease-duration=" + executionLease.toMillis() + "ms",
                "--asteria.broker.bucket-lease-duration=9s", "--asteria.broker.bucket-renew-interval=1s",
                "--asteria.broker.bucket-renew-batch-size=" + bucketRenewBatchSize,
                "--asteria.broker.stop-confirmation-timeout=500ms", "--logging.level.root=WARN", "--debug=false",
                "--asteria.broker.http-address=http://127.0.0.1:" + web,
                "--spring.datasource.url=" + brokerDatabaseUrls.getOrDefault(id, url),
                "--spring.datasource.hikari.initialization-fail-timeout=10000",
                "--spring.datasource.username=" + user,
                "--spring.datasource.password=" + password));
        if (faults) {
            arguments.add("--asteria.broker.request-timeout=" + brokerRequestTimeoutMillis + "ms");
        }
        if (rebalance == null) {
            arguments.add("--asteria.broker.rebalance-enabled=false");
        } else {
            arguments.addAll(List.of("--asteria.broker.rebalance-check-interval=200ms",
                    "--asteria.broker.rebalance-lease-duration=" + rebalance.coordinatorLeaseMillis + "ms", "--asteria.broker.rebalance-renew-interval=1s",
                    "--asteria.broker.rebalance-membership-stable-duration=600ms",
                    "--asteria.broker.rebalance-migration-interval=150ms",
                    "--asteria.broker.rebalance-drain-timeout=" + rebalance.drainTimeoutMillis + "ms",
                    "--asteria.broker.rebalance-max-migration-attempts=" + rebalance.maxAttempts,
                    "--asteria.broker.rebalance-retry-delay=" + rebalance.retryDelayMillis + "ms"));
        }
        if (!failover) {
            // Historical Phase 1/M2 cases assert fixed ownership through a Broker outage.
            arguments.add("--asteria.broker.failover-enabled=false");
        }
        if (!enableAdmission) {
            arguments.add("--asteria.scheduler.admission.enabled=false");
        }
        if (capacityDelay != null) {
            String interval = capacityDelay.toMillis() + "ms";
            arguments.add("--asteria.scheduler.admission.delay-min-interval=" + interval);
            arguments.add("--asteria.scheduler.admission.delay-max-interval=" + interval);
        }
        if (maxDelayedTasks != null) {
            arguments.add("--asteria.scheduler.admission.max-delayed-tasks=" + maxDelayedTasks);
        }
        if (maxDelayCount != null) {
            arguments.add("--asteria.scheduler.admission.max-delay-count=" + maxDelayCount);
        }
        int control = port();
        arguments.add(0, Integer.toString(control));
        return launch(id, web, rpc, control, "dev.asteria.test.BrokerProcess", arguments);
    }

    Child launch(String id, int web, int rpc, int control, String main, List<String> arguments) throws Exception {
        Path log = evidence.getParent().resolve(id + "-" + children.size() + ".log");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        if (rebalance != null) {
            command.addAll(List.of("-Xms32m", "-Xmx192m", "-XX:ActiveProcessorCount=2"));
        }
        if (observationMode != null) {
            int scrapePort = port();
            scrapePorts.put(id, scrapePort);
            command.addAll(List.of("-Xms128m", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-XX:+UseSerialGC",
                    "-Dasteria.metrics.port=" + scrapePort,
                    "-Dasteria.metrics.enabled=" + !"off".equals(observationMode),
                    "-Dasteria.observability.structured-logging-enabled=" + List.of("logs", "trace").contains(observationMode),
                    "-Dasteria.observability.task-log-sample-rate=" + ("trace".equals(observationMode) ? "1" : "0.01"),
                    "-Dlogging.level.dev.asteria.events=INFO", "-Dasteria.test.observation=true"));
        }
        int debugPort = faults ? port() : 0;
        if (debugPort != 0) {
            command.add("-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:" + debugPort);
        }
        command.addAll(List.of("-cp", classpath, main));
        command.addAll(arguments);
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        Child child = new Child(id, web, rpc, control, debugPort, process, log);
        children.add(child);
        return child;
    }

    void await(Check condition, String failure) throws Exception {
        await(condition, Duration.ofSeconds(30), failure);
    }

    void await(Check condition, Duration timeout, String failure) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (haMetrics != null) {
                haMetrics.observe();
            }
            if (condition.ready()) {
                return;
            }
            Thread.sleep(40);
        }
        fail(failure + "\n" + children.stream().map(Child::logs).reduce("", String::concat));
    }

    void ready(Child broker) throws Exception {
        java.time.Instant expectedStart = null;
        try {
            expectedStart = broker.process.toHandle().info().startInstant().orElse(null);
        } catch (Exception unavailable) {
            // Missing identity evidence disables attach without affecting normal readiness.
        }
        long started = System.nanoTime();
        try {
            await(() -> {
                assertTrue(broker.process.isAlive(), broker.logs());
                try {
                    return request(broker, "GET", "/health", null).statusCode() == 200;
                } catch (Exception unavailable) {
                    return false;
                }
            }, rebalance == null ? Duration.ofSeconds(30) : Duration.ofSeconds(120),
                    "Broker is not ready: " + broker.id);
        } catch (AssertionError failure) {
            try {
                recordStartupFailure(broker, expectedStart, started, failure);
            } catch (Exception | AssertionError diagnosticFailure) {
                failure.addSuppressed(diagnosticFailure);
            }
            throw failure;
        }
        if (rebalance != null) {
            evidence("Broker readiness", Map.of("id", broker.id, "pid", broker.process.pid(),
                    "awaitMillis", Duration.ofNanos(System.nanoTime() - started).toMillis()));
        }
    }

    /** Observes an already failed startup before constructor cleanup; never changes its verdict. */
    private void recordStartupFailure(Child broker, java.time.Instant expectedStart, long started,
                                      AssertionError originalFailure) throws Exception {
        long diagnosticStarted = System.nanoTime();
        Map<String, Object> snapshot = new java.util.LinkedHashMap<>();
        snapshot.put("phase", "readiness-failed-before-constructor-cleanup");
        snapshot.put("schema", schema);
        snapshot.put("brokerId", broker.id);
        snapshot.put("pid", broker.process.pid());
        snapshot.put("expectedStartUtc", expectedStart == null ? "unavailable" : expectedStart.toString());
        snapshot.put("fixturePid", ProcessHandle.current().pid());
        snapshot.put("failureObservedUtc", java.time.Instant.now().toString());
        snapshot.put("failedAwaitMillis", Duration.ofNanos(System.nanoTime() - started).toMillis());
        List<Map<String, Object>> dumps = new ArrayList<>();
        snapshot.put("threadObservations", dumps);
        try {
            String suffix = java.io.File.separatorChar == '\\' ? ".exe" : "";
            Path expectedJava = Path.of(System.getProperty("java.home"), "bin", "java" + suffix);
            Path jcmd = expectedJava.resolveSibling("jcmd" + suffix);
            for (int index = 0; index < 2; index++) {
                if (index > 0) {
                    long intervalStarted = System.nanoTime();
                    Thread.sleep(250);
                    snapshot.put("dumpIntervalMillis", Duration.ofNanos(System.nanoTime() - intervalStarted).toMillis());
                }
                Map<String, Object> observation = new java.util.LinkedHashMap<>();
                dumps.add(observation);
                observation.put("observedUtc", java.time.Instant.now().toString());
                Process observer = null;
                try {
                    ProcessHandle handle = broker.process.toHandle();
                    ProcessHandle.Info info = handle.info();
                    long parent = handle.parent().map(ProcessHandle::pid).orElse(-1L);
                    String command = info.command().orElse("");
                    observation.put("parentPid", parent);
                    observation.put("startUtc", info.startInstant().map(Object::toString).orElse("unavailable"));
                    observation.put("javaExecutable", command);
                    boolean owned = children.contains(broker) && broker.http > 0 && broker.process.isAlive()
                            && handle.isAlive() && expectedStart != null
                            && info.startInstant().filter(expectedStart::equals).isPresent()
                            && parent == ProcessHandle.current().pid() && !command.isEmpty()
                            && Files.isSameFile(Path.of(command), expectedJava);
                    observation.put("ownedIdentityVerified", owned);
                    if (!owned || !Files.isRegularFile(jcmd)) {
                        observation.put("skipped", !owned ? "live owned identity not proven" : "jcmd unavailable");
                        continue;
                    }
                    Path dump = evidence.getParent().resolve("startup-" + broker.id + "-"
                            + broker.process.pid() + "-threads-" + (index + 1) + ".txt");
                    observation.put("file", dump.getFileName().toString());
                    // Recheck the original Process handle immediately before starting this owned observer.
                    if (!broker.process.isAlive() || !handle.isAlive()
                            || !handle.info().startInstant().filter(expectedStart::equals).isPresent()
                            || handle.parent().map(ProcessHandle::pid).orElse(-1L) != ProcessHandle.current().pid()
                            || !Files.isSameFile(Path.of(handle.info().command().orElse("")), expectedJava)) {
                        observation.put("skipped", "owned identity changed before attach");
                        continue;
                    }
                    observer = new ProcessBuilder(jcmd.toString(), Long.toString(broker.process.pid()),
                            "Thread.print", "-l").redirectErrorStream(true).redirectOutput(dump.toFile()).start();
                    observation.put("observerPid", observer.pid());
                    boolean completed = observer.waitFor(5, TimeUnit.SECONDS);
                    observation.put("timedOut", !completed);
                    if (completed) {
                        observation.put("exitCode", observer.exitValue());
                    }
                } catch (Exception diagnosticFailure) {
                    observation.put("failureType", diagnosticFailure.getClass().getName());
                    observation.put("skipped", "owned attach could not be completed");
                    originalFailure.addSuppressed(new IllegalStateException(
                            "Startup diagnostic failed: " + diagnosticFailure.getClass().getName()));
                } finally {
                    if (observer != null && observer.isAlive()) {
                        observer.destroyForcibly();
                        observation.put("observerStopped", observer.waitFor(1, TimeUnit.SECONDS));
                    }
                }
            }
            try {
                HttpResponse<String> response = request(broker, "GET", "/health", null);
                snapshot.put("postDumpHealth", Map.of("observedUtc", java.time.Instant.now().toString(),
                        "status", response.statusCode(), "body", response.body().substring(0, Math.min(4096, response.body().length()))));
            } catch (Exception diagnosticFailure) {
                snapshot.put("postDumpHealthFailureType", diagnosticFailure.getClass().getName());
                originalFailure.addSuppressed(new IllegalStateException(
                        "Startup diagnostic failed: " + diagnosticFailure.getClass().getName()));
            }
            // Each query uses a fresh direct connection, never a fault proxy or an application pool.
            String diagnosticUrl = url.replaceAll("(?i)([?&])(connectTimeout|socketTimeout)=[^&]*", "$1")
                    .replace("?&", "?").replace("&&", "&");
            diagnosticUrl += (diagnosticUrl.contains("?") ? "&" : "?") + "connectTimeout=1000&socketTimeout=2000";
            JdbcTemplate observerJdbc = new JdbcTemplate(new DriverManagerDataSource(diagnosticUrl, user, password));
            observerJdbc.setQueryTimeout(2);
            observerJdbc.setMaxRows(256);
            Map<String, String> queries = new java.util.LinkedHashMap<>();
            queries.put("databaseTime", "SELECT CURRENT_TIMESTAMP(3) AS db_now");
            queries.put("flyway", "SELECT installed_rank,version,description,type,installed_on,execution_time,success "
                    + "FROM flyway_schema_history ORDER BY installed_rank LIMIT 128");
            queries.put("members", "SELECT * FROM ast_brokers ORDER BY id LIMIT 128");
            queries.put("buckets", "SELECT * FROM ast_buckets ORDER BY id LIMIT 128");
            queries.put("processlist", "SELECT ID,DB,COMMAND,TIME,STATE FROM information_schema.PROCESSLIST WHERE DB=? LIMIT 128");
            queries.put("metadataLocks", "SELECT l.OBJECT_TYPE,l.OBJECT_SCHEMA,l.OBJECT_NAME,l.LOCK_TYPE,l.LOCK_DURATION,"
                    + "l.LOCK_STATUS,t.PROCESSLIST_ID FROM performance_schema.metadata_locks l JOIN performance_schema.threads t "
                    + "ON t.THREAD_ID=l.OWNER_THREAD_ID WHERE l.OBJECT_SCHEMA=? AND t.PROCESSLIST_DB=? LIMIT 128");
            Map<String, Object> database = new java.util.LinkedHashMap<>();
            snapshot.put("database", database);
            for (Map.Entry<String, String> query : queries.entrySet()) {
                try {
                    Object[] parameters = "metadataLocks".equals(query.getKey()) ? new Object[] {schema, schema}
                            : "processlist".equals(query.getKey()) ? new Object[] {schema} : new Object[0];
                    database.put(query.getKey(), Map.of("observedUtc", java.time.Instant.now().toString(),
                            "rows", observerJdbc.queryForList(query.getValue(), parameters)));
                } catch (Exception diagnosticFailure) {
                    database.put(query.getKey(), Map.of("failureType", diagnosticFailure.getClass().getName()));
                    originalFailure.addSuppressed(new IllegalStateException(
                            "Startup diagnostic failed: " + diagnosticFailure.getClass().getName()));
                }
            }
        } finally {
            snapshot.put("diagnosticElapsedMillis", Duration.ofNanos(System.nanoTime() - diagnosticStarted).toMillis());
            Files.writeString(evidence.getParent().resolve("startup-failure-" + broker.id + "-"
                    + broker.process.pid() + ".json"), Json.write(snapshot), StandardCharsets.UTF_8);
        }
    }

    void registered() throws Exception {
        long started = System.nanoTime();
        try {
            await(() -> {
                for (Child worker : workers) {
                    assertTrue(worker.process.isAlive(), worker.logs());
                    try {
                        if (control(worker, Map.of("command", "status")).path("registered").asInt() != liveBrokerCount()) {
                            return false;
                        }
                    } catch (java.net.ConnectException unavailable) {
                        return false;
                    }
                }
                return jdbc.queryForObject("SELECT COUNT(*) FROM ast_worker_presence p JOIN ast_brokers m "
                        + "ON m.id=p.broker_id WHERE p.online=TRUE AND m.instance_id IS NOT NULL "
                        + "AND m.status='ONLINE' AND m.heartbeat_at_ms>"
                        + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)-10000",
                        Integer.class) == liveBrokerCount() * 3;
            }, "Three Worker JVMs must register independently with every Broker");
        } catch (Exception | AssertionError failure) {
            try {
                recordRegistrationFailure(started);
            } catch (Exception | AssertionError diagnosticFailure) {
                failure.addSuppressed(diagnosticFailure);
            }
            throw failure;
        }
    }

    private void recordRegistrationFailure(long started) throws Exception {
        Map<String, Object> snapshot = new java.util.LinkedHashMap<>();
        snapshot.put("schema", schema);
        snapshot.put("observedUtc", java.time.Instant.now().toString());
        snapshot.put("failedAwaitMillis", Duration.ofNanos(System.nanoTime() - started).toMillis());
        snapshot.put("nonTransactionalDiagnostic", true);
        snapshot.put("liveBrokerCount", liveBrokerCount());
        snapshot.put("children", children.stream().map(child -> Map.of("id", child.id,
                "pid", child.process.pid(), "alive", child.process.isAlive())).toList());
        List<Map<String, Object>> workerStatuses = new ArrayList<>();
        snapshot.put("workerStatuses", workerStatuses);
        for (Child worker : workers) {
            Map<String, Object> status = new java.util.LinkedHashMap<>();
            workerStatuses.add(status);
            status.put("id", worker.id);
            status.put("pid", worker.process.pid());
            status.put("alive", worker.process.isAlive());
            status.put("observedUtc", java.time.Instant.now().toString());
            try {
                status.put("status", control(worker, Map.of("command", "status")));
            } catch (Exception | AssertionError unavailable) {
                status.put("failureType", unavailable.getClass().getName());
            }
        }
        String diagnosticUrl = url.replaceAll("(?i)([?&])(connectTimeout|socketTimeout)=[^&]*", "$1")
                .replace("?&", "?").replace("&&", "&");
        diagnosticUrl += (diagnosticUrl.contains("?") ? "&" : "?") + "connectTimeout=1000&socketTimeout=2000";
        JdbcTemplate observerJdbc = new JdbcTemplate(new DriverManagerDataSource(diagnosticUrl, user, password));
        observerJdbc.setQueryTimeout(2);
        Map<String, String> queries = new java.util.LinkedHashMap<>();
        queries.put("databaseTime", "SELECT DATABASE() AS schema_name, "
                + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AS db_now_ms");
        queries.put("members", "SELECT * FROM ast_brokers ORDER BY id");
        queries.put("workerPresence", "SELECT * FROM ast_worker_presence ORDER BY worker_id,broker_id");
        Map<String, Object> database = new java.util.LinkedHashMap<>();
        snapshot.put("database", database);
        try {
            for (Map.Entry<String, String> query : queries.entrySet()) {
                try {
                    database.put(query.getKey(), Map.of("observedUtc", java.time.Instant.now().toString(),
                            "rows", observerJdbc.queryForList(query.getValue())));
                } catch (Exception | AssertionError unavailable) {
                    database.put(query.getKey(), Map.of("failureType", unavailable.getClass().getName()));
                }
            }
        } finally {
            snapshot.put("completedUtc", java.time.Instant.now().toString());
            Files.writeString(evidence.getParent().resolve("registration-failure-" + started + ".json"),
                    Json.write(snapshot), StandardCharsets.UTF_8);
        }
    }

    /** Waits for the restarted Broker's own persisted Buckets to bind to its current session. */
    void awaitCurrentBrokerBuckets(Child owner) throws Exception {
        await(() -> {
            Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets WHERE owner_broker_id=?",
                    Integer.class, owner.id);
            Integer unavailable = jdbc.queryForObject("SELECT COUNT(*) FROM ast_buckets b "
                            + "LEFT JOIN ast_brokers m ON m.id=b.owner_broker_id "
                            + "WHERE b.owner_broker_id=? AND (b.owner_instance_id IS NULL "
                            + "OR m.instance_id IS NULL OR b.owner_instance_id<>m.instance_id "
                            + "OR b.state<>'ACTIVE' OR m.status<>'ONLINE' OR b.lease_expire_at_ms<="
                            + "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED))",
                    Integer.class, owner.id);
            return count != null && count > 0 && unavailable != null && unavailable == 0;
        }, Duration.ofSeconds(60), "Restarted Broker's Buckets must belong to its current session: " + owner.id);
    }

    JsonNode control(Child worker, Object command) throws Exception {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", worker.control), 1000);
            socket.setSoTimeout(6000);
            try (PrintWriter output = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8);
                 BufferedReader input = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
                output.println(Json.write(command));
                String response = input.readLine();
                assertNotNull(response, worker.logs());
                JsonNode value = Json.read(response, JsonNode.class);
                assertFalse(value.has("error"), value.toString());
                return value;
            }
        }
    }

    JsonNode jvmSample(Child child) throws Exception {
        return control(child, Map.of("command", "jvm-sample"));
    }

    Child worker(String id) {
        return workers.stream().filter(worker -> worker.id.equals(id)).findFirst().orElseThrow();
    }

    void restartWorker(Child previous) throws Exception {
        restartWorker(previous, 100);
    }

    void restartWorker(Child previous, long heartbeatMillis) throws Exception {
        assertFalse(previous.process.isAlive());
        int control = port();
        Child replacement = launch(previous.id, 0, 0, control, "dev.asteria.test.WorkerProcess",
                workerArguments(previous.id, control, heartbeatMillis));
        workers.set(workers.indexOf(previous), replacement);
    }

    List<String> workerArguments(String id, int control, long heartbeatMillis) {
        List<String> arguments = new ArrayList<>(List.of(id,
                "brokers=" + brokerIds().stream().map(broker -> Integer.toString(workerPort(id, broker)))
                        .collect(java.util.stream.Collectors.joining(",")),
                Integer.toString(control), Long.toString(heartbeatMillis)));
        if (faults || workerConcurrency != 1) {
            arguments.add(Long.toString(workerRequestTimeoutMillis));
        }
        if (workerConcurrency != 1) {
            arguments.add(Integer.toString(workerConcurrency));
        }
        return arguments;
    }

    int workerPort(String workerId, String brokerId) {
        return faults ? proxy(workerId, brokerId).getPort() : reservedEndpoints.get(brokerId)[1];
    }

    FrameFaultProxy proxy(String workerId, String brokerId) {
        return proxies.get(workerId).get(brokerId);
    }

    JvmPause pause(String workerId) throws Exception {
        return pause(worker(workerId));
    }

    JvmPause pause(Child child) throws Exception {
        JvmPause pause = JvmPause.attach(child.debugPort);
        pauses.add(pause);
        pause.suspend();
        return pause;
    }

    Child broker(String id) {
        return switch (id) {
            case "A" -> a;
            case "B" -> b;
            case "C" -> c;
            case "D" -> d;
            default -> throw new IllegalArgumentException("Unknown Broker " + id);
        };
    }

    Child restartBroker(Child previous) throws Exception {
        return restartBroker(previous, admissionEnabled);
    }

    Child restartBroker(Child previous, boolean enableAdmission) throws Exception {
        assertFalse(previous.process.isAlive(), "Previous Broker must be stopped explicitly");
        Child replacement = launchBroker(previous.id, previous.http, previous.rpc, enableAdmission);
        switch (previous.id) {
            case "A" -> a = replacement;
            case "B" -> b = replacement;
            case "C" -> c = replacement;
            case "D" -> d = replacement;
            default -> throw new IllegalArgumentException(previous.id);
        }
        ready(replacement);
        return replacement;
    }

    List<String> brokerIds() {
        if (rebalance != null) {
            return List.of("A", "B", "C", "D");
        }
        if (brokerCount == 1) {
            return List.of("A");
        }
        return brokerCount == 3 ? List.of("A", "B", "C") : List.of("A", "B");
    }

    int liveBrokerCount() {
        return (int) children.stream().filter(child -> child.http > 0 && child.process.isAlive()).count();
    }

    Child joinBroker(String id) throws Exception {
        assertNotNull(rebalance);
        Child previous = broker(id);
        assertTrue(previous == null || !previous.process.isAlive());
        int[] endpoint = reservedEndpoints.get(id);
        Child child = launchBroker(id, endpoint[0], endpoint[1]);
        switch (id) {
            case "A" -> a = child;
            case "B" -> b = child;
            case "C" -> c = child;
            case "D" -> d = child;
            default -> throw new IllegalArgumentException(id);
        }
        ready(child);
        registered();
        recordTopology();
        return child;
    }

    HttpResponse<String> request(Child broker, String method, String path, Object body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(broker.address() + "/api/v1" + path))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(Json.write(body))).build(), HttpResponse.BodyHandlers.ofString());
    }

    /** Waits for a confirmed target owner to expose its newly transferred local grant. */
    HttpResponse<String> requestWhenOwned(Child owner, String method, String path, Object body, int bucketId)
            throws Exception {
        java.util.concurrent.atomic.AtomicReference<HttpResponse<String>> result = new java.util.concurrent.atomic.AtomicReference<>();
        await(() -> {
            HttpResponse<String> response = request(owner, method, path, body);
            result.set(response);
            if (response.statusCode() != 409) {
                return true;
            }
            JsonNode error = Json.read(response.body(), JsonNode.class);
            return !error.path("bucketId").isInt() || error.path("bucketId").asInt() != bucketId
                    || !"ACTIVE".equals(error.path("state").asText()) || !error.path("valid").asBoolean(false)
                    || !owner.id.equals(error.path("ownerBrokerId").asText())
                    || !owner.address().equals(error.path("ownerHttpAddress").asText());
        }, "Target owner did not expose Bucket " + bucketId + " for " + method + " " + path);
        return result.get();
    }

    JsonNode json(Child broker, String method, String path, Object body) throws Exception {
        if ("POST".equals(method) && "/bucket-transfers".equals(path) && body instanceof Map<?, ?> transfer) {
            int bucketId = ((Number) transfer.get("bucketId")).intValue();
            broker = broker(buckets.getBucket(bucketId).getOwnerBrokerId());
        } else if ("POST".equals(method) && path.startsWith("/bucket-transfers/") && path.endsWith("/cancel")) {
            String id = path.substring("/bucket-transfers/".length(), path.length() - "/cancel".length());
            int bucketId = buckets.getTransfer(id).getBucketId();
            broker = broker(buckets.getBucket(bucketId).getOwnerBrokerId());
        }
        HttpResponse<String> response = request(broker, method, path, body);
        assertTrue(response.statusCode() >= 200 && response.statusCode() < 300,
                method + " " + path + ": " + response.statusCode() + " " + response.body());
        return Json.read(response.body(), JsonNode.class);
    }

    String trigger(Map<String, Object> overrides) throws Exception {
        return triggerOwned(null, overrides);
    }

    String triggerOwned(String owner, Map<String, Object> overrides) throws Exception {
        String id;
        do {
            id = json(a, "POST", "/triggers", Map.of("name", "e2e-" + UUID.randomUUID())).path("id").asText();
        } while (!"ACTIVE".equals(buckets.getBucket(buckets.bucketFor(id)).getState())
                || (owner != null && !buckets.getBucket(buckets.bucketFor(id)).getOwnerBrokerId().equals(owner)));
        Map<String, Object> configuration = new HashMap<>();
        configuration.put("applicationName", "phase1-e2e");
        configuration.put("executorName", "execute");
        configuration.put("parameters", Map.of());
        configuration.putAll(overrides);
        json(a, "PUT", "/triggers/" + id + "/draft", configuration);
        int bucketId = buckets.bucketFor(id);
        Child ownerBroker = broker(buckets.getBucket(bucketId).getOwnerBrokerId());
        HttpResponse<String> published = requestWhenOwned(ownerBroker, "POST", "/triggers/" + id + "/publish",
                null, bucketId);
        assertEquals(200, published.statusCode(), published.body());
        assertEquals(1, Json.read(published.body(), JsonNode.class).path("revision").asInt());
        HttpResponse<String> enabled = requestWhenOwned(ownerBroker, "POST", "/triggers/" + id + "/enable",
                null, bucketId);
        assertEquals(200, enabled.statusCode(), enabled.body());
        return id;
    }

    String fire(String trigger) throws Exception {
        int bucket = buckets.bucketFor(trigger);
        String owner = buckets.getBucket(bucket).getOwnerBrokerId();
        HttpResponse<String> response = requestWhenOwned(broker(owner), "POST", "/triggers/" + trigger + "/fire",
                null, bucket);
        assertEquals(202, response.statusCode(), response.body());
        return Json.read(response.body(), JsonNode.class).path("id").asText();
    }

    ExecutionSnapshot snapshot(String runId) {
        return snapshot(runId, null);
    }

    ExecutionSnapshot snapshot(String runId, String taskId) {
        var transaction = new org.springframework.transaction.support.TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(jdbc.getDataSource()));
        return transaction.execute(status -> {
            RunData run = store.getRun(runId);
            TaskData selected = taskId == null ? task(run) : task(run, taskId);
            return new ExecutionSnapshot(run, new TaskAttemptRepository(jdbc.getDataSource())
                    .listByTask(selected.getId()));
        });
    }

    void rejectWrongToken(String runId, TaskData task) throws Exception {
        TaskAttempt current = new TaskAttemptRepository(jdbc.getDataSource()).find(task.getId(), task.getCurrentAttemptNo()).orElseThrow();
        String wrongToken = Long.toString(current.getFencingToken() + 100);
        Child worker = worker(task.getWorkerId());
        int origin = workerPort(worker.id, store.getRun(runId).getBrokerId());
        await(() -> calls(worker, task.getId()) > 0,
                "Handler must observe its original DispatchTask before fenced reports are injected");
        ExecutionSnapshot before = snapshot(runId, task.getId());
        for (String type : List.of("TASK_STARTED", "TASK_SUCCESS", "TASK_FAILED", "TASK_STOPPED")) {
            JsonNode ack = control(worker, Map.of("command", "fenced-report", "type", type, "taskId", task.getId(),
                    "attemptNo", task.getCurrentAttemptNo(), "fencingToken", wrongToken, "rpcPort", origin));
            assertEquals("REJECTED", ack.path("disposition").asText());
            assertEquals("STALE_ATTEMPT", ack.path("rejectionCode").asText());
            assertEquals(wrongToken, ack.path("fencingToken").asText());
        }
        JsonNode renewal = control(worker, Map.of("command", "renew", "taskId", task.getId(), "jobId", task.getJobId(),
                "executionId", task.getExecutionId(), "attemptNo", task.getCurrentAttemptNo(), "fencingToken", wrongToken,
                "renewSeq", current.getLeaseRenewSeq() + 1, "rpcPort", origin));
        assertEquals("STALE_ATTEMPT", renewal.path("rejectionCode").asText());
        assertTrue(renewal.path("leaseExpireAt").isMissingNode() || renewal.path("leaseExpireAt").isNull());
        ExecutionSnapshot after = snapshot(runId, task.getId());
        assertEquals(businessSnapshot(before.run), businessSnapshot(after.run));
        assertEquals(attemptBusinessSnapshot(before.attempts.get(before.attempts.size() - 1)),
                attemptBusinessSnapshot(after.attempts.get(after.attempts.size() - 1)));
        assertEquals(after.attempts.get(after.attempts.size() - 1).getLeaseRenewSeq()
                        - before.attempts.get(before.attempts.size() - 1).getLeaseRenewSeq(),
                task(after.run, task.getId()).getVersion() - task(before.run, task.getId()).getVersion());
    }

    RunData completed(String trigger, String status) throws Exception {
        return waitRun(fire(trigger), status);
    }

    RunData waitRun(String run, String status) throws Exception {
        await(() -> store.getRun(run).getStatus().equals(status), "Run " + run + " expected " + status
                + " actual " + Json.write(store.getRun(run)));
        RunData result = store.getRun(run);
        JsonNode response = json(a, "GET", "/runs/" + run, null);
        assertEquals(status, response.path("status").asText());
        for (JobData job : result.getJobs()) {
            for (TaskData task : job.getTasks()) {
                if ("SUCCESS".equals(task.getStatus())) {
                    assertProcessResult(task);
                }
            }
        }
        return result;
    }

    void disable(String trigger) throws Exception {
        int bucketId = buckets.bucketFor(trigger);
        String path = "/triggers/" + trigger + "/disable";
        await(() -> {
            Child owner = broker(buckets.getBucket(bucketId).getOwnerBrokerId());
            HttpResponse<String> response = request(owner, "POST", path, null);
            if (response.statusCode() == 409) {
                JsonNode conflict = Json.read(response.body(), JsonNode.class);
                if (conflict.path("bucketId").asInt(-1) == bucketId) {
                    // A handoff may have committed between the owner read and this HTTP call.
                    return false;
                }
            }
            assertEquals(200, response.statusCode(), path + ": " + response.body());
            assertFalse(Json.read(response.body(), JsonNode.class).path("enabled").asBoolean(true));
            return true;
        }, "Current owner did not disable Trigger " + trigger);
    }

    List<RunData> scheduled(String trigger, int count) throws Exception {
        await(() -> jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=? AND status='SUCCESS'",
                Integer.class, trigger) >= count, "Scheduled trigger did not create successful Runs: " + trigger);
        disable(trigger);
        await(() -> jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE trigger_id=? AND status NOT IN ('SUCCESS','FAILED')",
                Integer.class, trigger) == 0, "Scheduled Runs did not finish before disabling");
        List<RunData> runs = jdbc.query("SELECT r.id FROM ast_runs r JOIN ast_occurrences o ON o.id=r.occurrence_id "
                        + "WHERE r.trigger_id=? ORDER BY o.fire_time_ms,r.id",
                (rs, index) -> store.getRun(rs.getString(1)), trigger);
        assertTrue(runs.size() >= count);
        for (RunData run : runs) {
            assertEquals("SUCCESS", run.getStatus());
            assertNotNull(run.getOccurrenceId());
            assertEquals(buckets.getBucket(run.getBucketId()).getOwnerBrokerId(), run.getBrokerId());
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs WHERE occurrence_id=?", Integer.class, run.getOccurrenceId()));
            assertProcessResult(task(run));
        }
        evidence("scheduled occurrence order", Map.of("trigger", trigger, "runs", runs.stream().map(run -> Map.of(
                "run", run.getId(), "planned", planned(run), "finished", task(run).getFinishedTime().toEpochMilli(),
                "owner", run.getBrokerId())).toList()));
        return runs;
    }

    long planned(RunData run) {
        return jdbc.queryForObject("SELECT fire_time_ms FROM ast_occurrences WHERE id=?", Long.class, run.getOccurrenceId());
    }

    void release(String gate) throws Exception {
        for (Child worker : workers) {
            control(worker, Map.of("command", "release", "gate", gate));
        }
    }

    int calls(Child worker, String task) throws Exception {
        return control(worker, Map.of("command", "status")).path("calls").path(task).asInt();
    }

    void assertProcessResult(TaskData task) {
        JsonNode result = result(task);
        assertEquals(task.getWorkerId(), result.path("workerId").asText());
        assertEquals(worker(task.getWorkerId()).process.pid(), result.path("pid").asLong());
        assertEquals(task.getId(), result.path("taskId").asText());
        assertEquals(task.getJobId(), result.path("jobId").asText());
        assertEquals(task.getExecutionId(), result.path("executionId").asText());
        assertEquals(task.getCurrentAttemptNo(), result.path("attemptNo").asInt());
        assertEquals(store.runForTask(task.getId()).getId(), result.path("runId").asText());
        assertNotEquals(ProcessHandle.current().pid(), result.path("pid").asLong());
        TaskAttempt attempt = new TaskAttemptRepository(jdbc.getDataSource())
                .find(task.getId(), task.getCurrentAttemptNo()).orElseThrow();
        assertEquals(attempt.getFencingToken().toString(), result.path("fencingToken").asText());
        assertEquals(attempt.getDispatchedTime().plus(executionLease).toString(), result.path("leaseExpireAt").asText());
        assertEquals(executionLease.toMillis(), result.path("leaseDurationMillis").asLong());
        assertFalse(attempt.getLeaseExpireAt().isBefore(attempt.getDispatchedTime().plus(executionLease)));
        assertEquals(attempt.getFencingToken().longValue(), task.getLastFencingToken());
    }

    RunData workflow(List<String> executionNodes, List<Map<String, String>> edges, boolean failFirst) throws Exception {
        return workflow(executionNodes, edges, failFirst, 150);
    }

    RunData workflow(List<String> executionNodes, List<Map<String, String>> edges,
                             boolean failFirst, long durationMillis) throws Exception {
        String id = json(a, "POST", "/workflows", Map.of("name", "e2e-" + UUID.randomUUID())).path("id").asText();
        List<Map<String, Object>> nodes = new ArrayList<>();
        nodes.add(Map.of("nodeKey", "start", "type", "START"));
        for (String key : executionNodes) {
            String appointed = key.equals("c") ? "worker-B" : "worker-A";
            nodes.add(Map.of("nodeKey", key, "type", "EXECUTOR", "executor", Map.of(
                    "applicationName", "phase1-e2e", "executorName", "execute", "dispatch", appoint(appointed),
                    "parameters", Map.of("node", key, "durationMillis", durationMillis, "fail", failFirst && key.equals("a")))));
        }
        nodes.add(Map.of("nodeKey", "end", "type", "END"));
        json(a, "PUT", "/workflows/" + id + "/draft", Map.of("nodes", nodes, "edges", edges));
        json(a, "POST", "/workflows/" + id + "/publish", null);
        String trigger = trigger(Map.of("targetType", "WORKFLOW", "workflowId", id, "workflowRevision", 1));
        RunData run = completed(trigger, failFirst ? "FAILED" : "SUCCESS");
        assertEquals(id, run.getWorkflowId());
        assertEquals(1, run.getWorkflowRevision());
        assertEquals(executionNodes.size() + 2, run.getJobs().size());
        run.getJobs().stream().flatMap(job -> job.getTasks().stream()).filter(task -> task.getStatus().equals("SUCCESS"))
                .forEach(this::assertProcessResult);
        return run;
    }

    List<String> owners() {
        return buckets.buckets().stream().map(bucket -> bucket.getOwnerBrokerId()).toList();
    }

    void evidence(String scenario, Object details) throws Exception {
        Files.writeString(evidence, Json.write(Map.of("scenario", scenario, "details", details)) + System.lineSeparator(),
                StandardCharsets.UTF_8, java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
        System.out.println("E2E VERIFIED: " + scenario);
    }

    /** Records activation SQL time atomically with the Bucket update in this disposable database. */
    void auditBucketActivations() {
        jdbc.execute("CREATE TABLE test_bucket_activations (bucket_id INT NOT NULL, epoch BIGINT NOT NULL, "
                + "activated_at_ms BIGINT NOT NULL, PRIMARY KEY (bucket_id,epoch)) ENGINE=InnoDB");
        jdbc.execute("CREATE TRIGGER test_bucket_activation AFTER UPDATE ON ast_buckets FOR EACH ROW "
                + "INSERT INTO test_bucket_activations(bucket_id,epoch,activated_at_ms) "
                + "SELECT NEW.id,NEW.epoch,CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) "
                + "WHERE OLD.state='RECOVERING' AND NEW.state='ACTIVE' AND OLD.epoch=NEW.epoch");
    }

    private void recordClosingDatabaseDiagnostics() throws Exception {
        Map<String, Object> details = new java.util.LinkedHashMap<>();
        details.put("observerUtc", java.time.Instant.now().toString());
        details.put("observerNanos", System.nanoTime());
        details.put("nonTransactionalDiagnostic", true);
        try {
            details.put("databaseNowMs", jdbc.queryForObject(
                    "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)", Long.class));
            for (String table : List.of("ast_buckets", "ast_brokers", "ast_runs", "ast_jobs", "ast_tasks",
                    "ast_task_attempts", "ast_occurrences", "test_m6_gap_bucket_events", "test_bucket_activations")) {
                Integer exists = jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables "
                        + "WHERE table_schema=? AND table_name=?", Integer.class, schema, table);
                if (exists != null && exists == 1) {
                    details.put(table, jdbc.queryForList("SELECT * FROM " + table));
                }
            }
        } catch (Exception unavailable) {
            details.put("diagnosticFailure", unavailable.getClass().getName());
        }
        Files.writeString(evidence.getParent().resolve("closing-database-snapshot.json"), Json.write(details));
    }

    @Override
    public void close() throws Exception {
        List<AutoCloseable> cleanup = new ArrayList<>();
        if (captureDatabaseDiagnostics && schemaCreated) {
            cleanup.add(this::recordClosingDatabaseDiagnostics);
        }
        cleanup.addAll(pauses);
        for (int index = children.size() - 1; index >= 0; index--) {
            cleanup.add(children.get(index));
        }
        for (Map<String, FrameFaultProxy> endpoints : proxies.values()) {
            cleanup.addAll(endpoints.values());
        }
        for (Map<String, FrameFaultProxy> endpoints : proxies.values()) {
            for (FrameFaultProxy proxy : endpoints.values()) {
                cleanup.add(() -> assertTrue(proxy.failures().isEmpty(),
                        () -> "Unexpected proxy failures: " + proxy.failures()));
            }
        }
        cleanup.addAll(databaseProxies.values());
        cleanup.add(() -> {
            if (schemaCreated) {
                admin.execute("DROP DATABASE " + schema);
                schemaCreated = false;
            }
        });
        if (faults && Files.isDirectory(evidence.getParent())) {
            cleanup.add(() -> {
                List<Map<String, Object>> processEvidence = new ArrayList<>();
                for (Child child : children) {
                    assertFalse(child.process.isAlive(), child.logs());
                    processEvidence.add(Map.of("id", child.id, "pid", child.process.pid(), "alive", false));
                }
                Integer schemaCount = admin.queryForObject(
                        "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?", Integer.class, schema);
                assertEquals(0, schemaCount, "Fixture schema must be removed");
                Files.writeString(evidence.getParent().resolve("cleanup.json"),
                        Json.write(Map.of("schema", schema, "schemaRemoved", true, "children", processEvidence)),
                        StandardCharsets.UTF_8);
            });
        }
        AcceptanceCleanup.closeAll(cleanup);
    }
}
