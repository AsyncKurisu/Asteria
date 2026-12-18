package dev.asteria.common.metrics;

import dev.asteria.common.json.Json;
import dev.asteria.common.thread.NamedThreads;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;

/** One process-local registry. Business identifiers are only accepted by the event logger. */
public final class Telemetry implements AutoCloseable {
    public static final Telemetry OFF = new Telemetry();
    private static final System.Logger EVENTS = System.getLogger("dev.asteria.events");
    private static final Duration[] BUCKETS = Arrays.stream(new long[] {
            10, 50, 100, 250, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000,
            100_000, 200_000, 500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000,
            30_000_000, 60_000_000, 120_000_000, 300_000_000
    }).mapToObj(us -> Duration.ofNanos(us * 1000)).toArray(Duration[]::new);

    public enum Count {
        TASK_CREATED, TASK_COMPLETED, TASK_SUCCESS, TASK_FAILED, TASK_DEAD,
        ATTEMPT_STARTED, ATTEMPT_FAILED, ATTEMPT_LOST, ATTEMPT_RECOVERED, ATTEMPT_DISPATCHED,
        TASK_MANUAL_RETRY, TASK_MANUAL_COMPLETED, ADAPTIVE_SELECTION_COUNT,
        BUCKET_LEASE_RENEW_SUCCESS, BUCKET_LEASE_RENEW_FAILURE, BUCKET_FAILOVER_COUNT,
        BUCKET_REBALANCE_COUNT, STALE_BROKER_WRITE_REJECTED, STALE_ATTEMPT_CALLBACK_REJECTED,
        TIMING_ORIGIN_MISSING, TIMING_ORIGIN_EVICTED, TIMING_CLOCK_UNVERIFIED,
        TIMING_INVALID, LOG_DROPPED
    }

    public enum Latency {
        SCHEDULE("schedule.latency"), DISPATCH("dispatch.latency"), COMPLETION("completion.latency"),
        E2E("task.e2e.latency"), QUEUE("queue.latency"), EXECUTION("execution.duration"),
        STARTED("worker.started.rtt"), REPORT("worker.report.rtt"), ACK("worker.completion.ack.latency");

        final String name;

        Latency(String name) {
            this.name = name;
        }
    }

    private final Map<Count, Counter> counts = new EnumMap<>(Count.class);
    private final Map<Latency, Timer> timers = new EnumMap<>(Latency.class);
    private PrometheusMeterRegistry registry;
    private JvmGcMetrics gc;
    private ScrapeServer server;
    private ThreadPoolExecutor logger;
    private double sampleRate;
    private String idKey;
    private ExperimentTrace experiment;
    private String id;

    public ExperimentTrace experiment() {
        return experiment;
    }
    private long verifiedUntil;
    private long errorNanos;

    private Telemetry() {
    }

    public static Telemetry open(boolean broker, String id, Function<String, String> properties) {
        boolean enabled = flag(properties, "asteria.metrics.enabled");
        boolean logging = flag(properties, "asteria.observability.structured-logging-enabled");
        if (!enabled && !logging) {
            return OFF;
        }
        Telemetry telemetry = new Telemetry();
        telemetry.idKey = broker ? "brokerId" : "workerId";
        telemetry.id = id;
        try {
            if (enabled) {
                telemetry.startMetrics(broker, properties);
                String directory = properties.apply("asteria.experiment.directory");
                if (directory != null) {
                    telemetry.experiment = new ExperimentTrace(java.nio.file.Path.of(directory), id,
                            Integer.parseInt(value(properties, "asteria.experiment.max-mib", "512")));
                }
            }
            if (logging) {
                telemetry.sampleRate = Double.parseDouble(value(properties,
                        "asteria.observability.task-log-sample-rate", "0.01"));
                if (!(telemetry.sampleRate >= 0 && telemetry.sampleRate <= 1)) {
                    throw new IllegalArgumentException("task-log-sample-rate must be in [0,1]");
                }
                telemetry.logger = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(4096), new NamedThreads("asteria-events"),
                        (event, executor) -> telemetry.increment(Count.LOG_DROPPED));
            }
            return telemetry;
        } catch (IOException | RuntimeException failure) {
            telemetry.close();
            throw new IllegalStateException("Cannot start Asteria observability", failure);
        }
    }

    private static String value(Function<String, String> source, String key, String fallback) {
        String value = source.apply(key);
        return value == null ? fallback : value;
    }

    private static boolean flag(Function<String, String> source, String key) {
        String value = value(source, key, "false");
        if (!"false".equalsIgnoreCase(value) && !"true".equalsIgnoreCase(value)) {
            throw new IllegalArgumentException("Invalid boolean: " + key);
        }
        return Boolean.parseBoolean(value);
    }

    private void startMetrics(boolean broker, Function<String, String> properties) throws IOException {
        String prefix = "asteria.metrics.";
        if (broker && properties.apply(prefix + "clock-verified-until") != null) {
            verifiedUntil = Instant.parse(properties.apply(prefix + "clock-verified-until")).toEpochMilli();
            long micros = Long.parseLong(value(properties, prefix + "clock-error-micros", "-1"));
            if (micros < 1 || micros > 1000) {
                throw new IllegalArgumentException("Verified combined clock error must be 1..1000 microseconds");
            }
            errorNanos = micros * 1000;
        }
        registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        registry.config().commonTags("role", broker ? "broker" : "worker");
        for (Count count : Count.values()) {
            if (broker || count == Count.LOG_DROPPED || count == Count.TIMING_INVALID) {
                String suffix = count.name().toLowerCase(java.util.Locale.ROOT).replace('_', '.');
                // Prometheus reserves the trailing "_created" for series creation timestamps.
                if (count == Count.TASK_CREATED) {
                    suffix = "task.created.count";
                }
                counts.put(count, registry.counter("asteria." + suffix));
            }
        }
        Latency[] enabled = broker
                ? new Latency[]{Latency.SCHEDULE, Latency.DISPATCH, Latency.COMPLETION, Latency.E2E}
                : new Latency[]{Latency.QUEUE, Latency.EXECUTION, Latency.STARTED, Latency.REPORT, Latency.ACK};
        for (Latency latency : enabled) {
            timers.put(latency, Timer.builder("asteria." + latency.name)
                    .serviceLevelObjectives(BUCKETS).register(registry));
        }
        new JvmMemoryMetrics().bindTo(registry);
        gc = new JvmGcMetrics();
        gc.bindTo(registry);
        server = new ScrapeServer(registry, value(properties, prefix + "bind-address", "127.0.0.1"),
                Integer.parseInt(value(properties, prefix + "port", broker ? "9401" : "9501")),
                value(properties, prefix + "path", "/metrics"));
    }

    public boolean enabled() {
        return registry != null;
    }

    public boolean logging() {
        return logger != null;
    }

    public int port() {
        return server == null ? -1 : server.port();
    }

    public void gauge(String suffix, LongSupplier source) {
        if (enabled()) {
            Gauge.builder("asteria." + suffix, source, LongSupplier::getAsLong)
                    .strongReference(true).register(registry);
        }
    }

    /** Only bind process-lifetime accumulators; their owner must retain a strong reference. */
    public void counter(String suffix, java.util.concurrent.atomic.LongAdder source, String... tags) {
        if (enabled()) {
            FunctionCounter.builder("asteria." + suffix, source, java.util.concurrent.atomic.LongAdder::sum)
                    .tags(tags).register(registry);
        }
    }

    public void increment(Count count) {
        Counter counter = counts.get(count);
        if (counter != null) {
            counter.increment();
        }
    }

    public void record(Latency latency, long nanos) {
        Timer timer = timers.get(latency);
        if (timer != null) {
            if (nanos < 0) {
                increment(Count.TIMING_INVALID);
            } else {
                timer.record(nanos, TimeUnit.NANOSECONDS);
            }
        }
    }

    public void completion(Instant finished, Instant committed) {
        if (committed.toEpochMilli() >= verifiedUntil) {
            increment(Count.TIMING_CLOCK_UNVERIFIED);
            return;
        }
        try {
            long nanos = Duration.between(finished, committed).toNanos();
            if (nanos <= errorNanos) {
                increment(Count.TIMING_INVALID);
                return;
            }
            record(Latency.COMPLETION, nanos);
        } catch (ArithmeticException failure) {
            increment(Count.TIMING_INVALID);
        }
    }

    public boolean sampled(String executionId) {
        return logging() && Integer.toUnsignedLong(executionId.hashCode()) < sampleRate * 0x1.0p32;
    }

    public void event(String event, Object... fields) {
        if (logger == null) {
            return;
        }
        Instant time = Instant.now();
        logger.execute(() -> {
            try {
                Map<String, Object> data = new LinkedHashMap<>();
                data.put("time", time.toString());
                data.put("event", event);
                data.put(idKey, id);
                for (int i = 0; i < fields.length; i += 2) {
                    if (fields[i + 1] != null) {
                        data.put((String) fields[i], fields[i + 1]);
                    }
                }
                EVENTS.log(System.Logger.Level.INFO, Json.write(data));
            } catch (RuntimeException failure) {
                increment(Count.LOG_DROPPED);
            }
        });
    }

    @Override
    public void close() {
        if (experiment != null) {
            experiment.close();
        }
        if (server != null) {
            server.close();
        }
        if (logger != null) {
            logger.shutdown();
            try {
                if (!logger.awaitTermination(2, TimeUnit.SECONDS)) {
                    logger.shutdownNow();
                }
            } catch (InterruptedException interrupted) {
                logger.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        if (gc != null) {
            gc.close();
        }
        if (registry != null) {
            registry.close();
        }
    }
}
