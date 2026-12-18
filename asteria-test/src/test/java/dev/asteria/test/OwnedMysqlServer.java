package dev.asteria.test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** A dedicated mysqld child, retained data directory and random loopback port owned by one test. */
final class OwnedMysqlServer implements AutoCloseable {
    private static final boolean WINDOWS = java.io.File.separatorChar == '\\';
    static final Path EXECUTABLE = Path.of(System.getProperty("asteria.test.mysqld",
            WINDOWS ? "C:/Program Files/MySQL/MySQL Server 8.0/bin/mysqld.exe" : "/usr/sbin/mysqld")).toAbsolutePath();
    final Path directory;
    final int port;
    final List<Map<String, Object>> lifecycle = new ArrayList<>();
    private final StartupProbe startupProbe;
    private Process child;
    private boolean childReady;

    OwnedMysqlServer() throws Exception {
        this((server, process) -> { });
    }

    OwnedMysqlServer(StartupProbe startupProbe) throws Exception {
        this.startupProbe = startupProbe;
        if (!Files.isRegularFile(EXECUTABLE)) {
            throw new IllegalStateException("Required owned mysqld executable is unavailable: " + EXECUTABLE);
        }
        Path root = (WINDOWS ? Path.of("target", "e2e", "owned-mysql")
                : Path.of(System.getProperty("java.io.tmpdir"))).toAbsolutePath().normalize();
        Files.createDirectories(root);
        directory = Files.createTempDirectory(root, "asteria-owned-").toRealPath();
        if (!directory.startsWith(root.toRealPath())) {
            throw new IllegalStateException("Owned data directory escaped test root");
        }
        port = ProcessPorts.allocate();
        if (port == 3307) {
            throw new IllegalStateException("Existing MySQL test port must never be used");
        }
        Process initialize = serverCommand("--initialize-insecure").redirectErrorStream(true)
                .redirectOutput(directory.resolve("initialize.log").toFile()).start();
        try {
            if (!initialize.waitFor(60, TimeUnit.SECONDS) || initialize.exitValue() != 0) {
                throw new IllegalStateException("Owned MySQL initialization failed; see " + directory);
            }
        } finally {
            if (initialize.isAlive()) {
                initialize.destroyForcibly();
                initialize.waitFor(10, TimeUnit.SECONDS);
            }
        }
        start();
    }

    private ProcessBuilder serverCommand(String... options) {
        List<String> command = new ArrayList<>(List.of(EXECUTABLE.toString(), "--no-defaults",
                "--basedir=" + EXECUTABLE.getParent().getParent(), "--datadir=" + directory.resolve("data")));
        if (WINDOWS) {
            command.add("--no-monitor");
        }
        command.addAll(List.of(options));
        return new ProcessBuilder(command).directory(directory.toFile());
    }

    String url() {
        return "jdbc:mysql://127.0.0.1:" + port + "/mysql?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectTimeout=1000&socketTimeout=2000";
    }

    synchronized long pid() {
        return child == null ? -1 : child.pid();
    }

    synchronized boolean isAlive() {
        return child != null && child.isAlive();
    }

    synchronized void start() throws Exception {
        if (child != null && child.isAlive()) {
            throw new IllegalStateException("Owned MySQL is already running");
        }
        long begin = System.nanoTime();
        String utc = Instant.now().toString();
        childReady = false;
        try {
            child = serverCommand("--pid-file=" + directory.resolve("server.pid"),
                    "--port=" + port, "--bind-address=127.0.0.1", "--mysqlx=0",
                    "--innodb-buffer-pool-size=64M", WINDOWS ? "--console" : "--socket=" + directory.resolve("owned.sock"))
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(directory.resolve("server.log").toFile()))
                    .start();
            startupProbe.afterSpawn(this, child);
            validateOwnedChild();
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            while (System.nanoTime() < deadline) {
                if (!child.isAlive()) {
                    throw new IllegalStateException("Owned MySQL exited; see " + directory);
                }
                try (Connection connection = DriverManager.getConnection(url(), "root", "")) {
                    if (connection.isValid(1)) {
                        verifyServerIdentity(connection);
                        childReady = true;
                        lifecycle.add(Map.of("event", "healthy", "pid", child.pid(), "port", port,
                                "beginNanos", begin, "endNanos", System.nanoTime(), "beginUtc", utc,
                                "endUtc", Instant.now().toString()));
                        return;
                    }
                } catch (java.sql.SQLException unavailable) {
                    Thread.sleep(50);
                }
            }
            throw new IllegalStateException("Owned MySQL health timeout; see " + directory);
        } catch (Exception failure) {
            lifecycle.add(Map.of("event", "startup-failed", "pid", pid(), "port", port,
                    "beginNanos", begin, "endNanos", System.nanoTime(), "beginUtc", utc,
                    "endUtc", Instant.now().toString(), "failure", failure.toString()));
            try {
                close();
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    synchronized void stop() throws Exception {
        if (child == null || !child.isAlive()) {
            return;
        }
        if (child.pid() == ProcessHandle.current().pid() || port == 3307) {
            throw new IllegalStateException("Invalid owned server identity");
        }
        if (childReady) {
            validateOwnedChild();
            long recordedPid = Long.parseLong(Files.readString(directory.resolve("server.pid")).trim());
            if (recordedPid != child.pid()) {
                throw new IllegalStateException("mysqld must be the owned direct child, not a monitor");
            }
        }
        long begin = System.nanoTime();
        String utc = Instant.now().toString();
        long pid = child.pid();
        // Before readiness, the exact Process returned by this helper's explicit launch is
        // already owned. A missing or invalid PID file must not prevent its bounded cleanup.
        child.destroy();
        if (!child.waitFor(15, TimeUnit.SECONDS)) {
            if (childReady) {
                validateOwnedChild();
            }
            child.destroyForcibly();
            if (!child.waitFor(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Owned MySQL child did not exit");
            }
        }
        lifecycle.add(Map.of("event", "stopped", "pid", pid, "port", port,
                "beginNanos", begin, "endNanos", System.nanoTime(), "beginUtc", utc,
                "endUtc", Instant.now().toString()));
    }

    private void verifyServerIdentity(Connection connection) throws Exception {
        try (var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT @@datadir,@@port,@@pid_file")) {
            if (!result.next() || !Path.of(result.getString(1)).toRealPath().equals(directory.resolve("data").toRealPath())
                    || result.getInt(2) != port
                    || !Path.of(result.getString(3)).toRealPath().equals(directory.resolve("server.pid").toRealPath())
                    || Long.parseLong(Files.readString(directory.resolve("server.pid")).trim()) != child.pid()) {
                throw new IllegalStateException("Server endpoint does not match the owned direct child/data/port");
            }
        }
    }

    private void validateOwnedChild() throws IOException {
        if (child == null || child.pid() == ProcessHandle.current().pid() || port == 3307) {
            throw new IllegalStateException("Invalid owned server identity");
        }
        String command = child.info().command().orElseThrow(() -> new IllegalStateException("Cannot verify owned executable"));
        if (!Path.of(command).toRealPath().equals(EXECUTABLE.toRealPath())
                || !Files.isDirectory(directory.resolve("data"))) {
            throw new IllegalStateException("Owned server validation failed");
        }
    }

    @Override
    public void close() throws Exception {
        Exception failure = null;
        try {
            stop();
        } catch (Exception stopFailure) {
            failure = stopFailure;
        }
        try {
            Files.writeString(directory.resolve("lifecycle.json"), dev.asteria.common.json.Json.write(lifecycle));
        } catch (Exception diagnosticFailure) {
            if (failure == null) {
                failure = diagnosticFailure;
            } else {
                failure.addSuppressed(diagnosticFailure);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    @FunctionalInterface
    interface StartupProbe {
        void afterSpawn(OwnedMysqlServer server, Process process) throws Exception;
    }
}
