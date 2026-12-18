package dev.asteria.common.metrics;

import dev.asteria.common.json.Json;
import dev.asteria.common.thread.NamedThreads;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.zip.GZIPOutputStream;

/** One process, one experiment. A missing seal or any loss invalidates the sample. */
public final class ExperimentTrace implements AutoCloseable {
    private final Path directory;
    private final String node;
    private final boolean routing = Boolean.getBoolean("asteria.experiment.routing");

    public boolean routing() {
        return routing;
    }

    private final long limit;
    private final LongAdder lost = new LongAdder();
    private final ThreadPoolExecutor writer = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(8192), new NamedThreads("experiment-writer"),
            (event, executor) -> lost.increment());
    private BufferedWriter stream;
    private long bytes;
    private long rows;
    private int part;
    private boolean broken;

    ExperimentTrace(Path root, String node, int mib) throws IOException {
        if (!node.matches("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}") || mib < 1 || mib > 65536) {
            throw new IllegalArgumentException("Invalid experiment trace configuration");
        }
        this.node = node;
        limit = mib * 1048576L;
        directory = Files.createDirectory(root.resolve(node));
        writer.prestartCoreThread();
    }

    /** Values are existing IDs, status codes and integer measurements, never payloads. */
    public void emit(String kind, long tick, Object... fields) {
        Instant now = Instant.now();
        long utc = now.getEpochSecond() * 1_000_000_000L + now.getNano() - (System.nanoTime() - tick);
        writer.execute(() -> {
            if (broken) {
                lost.increment();
                return;
            }
            try {
                String line = Json.write(new Object[]{kind, utc, tick, fields}) + "\n";
                int size = line.getBytes(StandardCharsets.UTF_8).length;
                if (bytes + size > limit) {
                    broken = true;
                    lost.increment();
                    return;
                }
                if (rows % 65536 == 0) {
                    if (stream != null) {
                        stream.close();
                    }
                    var path = directory.resolve("events-%05d.jsonl.gz".formatted(++part));
                    stream = new BufferedWriter(new OutputStreamWriter(new GZIPOutputStream(
                            Files.newOutputStream(path, StandardOpenOption.CREATE_NEW)), StandardCharsets.UTF_8));
                }
                stream.write(line);
                bytes += size;
                rows++;
            } catch (IOException | RuntimeException failure) {
                broken = true;
                lost.increment();
            }
        });
    }

    @Override
    public void close() {
        writer.shutdown();
        try {
            if (!writer.awaitTermination(15, TimeUnit.SECONDS)) {
                writer.shutdownNow();
                return;
            }
            if (stream != null) {
                stream.close();
            }
            Files.write(directory.resolve("seal.json"), Json.writeBytes(Map.of("node", node,
                    "pid", ProcessHandle.current().pid(), "rows", rows, "lost", lost.sum(),
                    "parts", part, "uncompressedBytes", bytes)), StandardOpenOption.CREATE_NEW);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (IOException failure) {
            System.getLogger(getClass().getName()).log(System.Logger.Level.ERROR, "Missing experiment seal", failure);
        }
    }
}
