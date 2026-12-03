package dev.asteria.test;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class OwnedMysqlServerE2ETest {
    @Test
    void healthyServerStillRequiresMatchingPidBeforeStop() throws Exception {
        OwnedMysqlServer server = new OwnedMysqlServer();
        String pidText = Files.readString(server.directory.resolve("server.pid"));
        try (server) {
            try {
                Files.writeString(server.directory.resolve("server.pid"), Long.toString(server.pid() + 1));
                assertThrows(IllegalStateException.class, server::stop);
                assertTrue(server.isAlive(), "Healthy stop must retain strict PID-file proof");
            } finally {
                Files.writeString(server.directory.resolve("server.pid"), pidText);
            }
        }
        assertFalse(server.isAlive());
    }

    @Test
    void partialConstructorFailurePreservesCauseAndStopsDirectChildWithoutPidFile() throws Exception {
        StartupFailure probe = new StartupFailure(true, false);
        try {
            Exception actual = assertThrows(Exception.class, () -> new OwnedMysqlServer(probe));
            assertAll(
                    () -> assertSame(probe.failure, actual, "Startup failure must remain primary"),
                    probe::assertStopped);
            probe.assertRepeatedCloseSafe();
        } finally {
            probe.rescueAndRecord();
        }
    }

    @Test
    void partialRestartFailureStopsNewChildAndCloseRemainsSafe() throws Exception {
        StartupFailure probe = new StartupFailure(false, false);
        try {
            OwnedMysqlServer server = new OwnedMysqlServer(probe);
            long originalPid = server.pid();
            server.stop();
            probe.armed = true;
            Exception actual = assertThrows(Exception.class, server::start);
            assertAll(
                    () -> assertSame(probe.failure, actual),
                    () -> assertNotEquals(originalPid, probe.process.pid()),
                    () -> assertFalse(ProcessHandle.of(originalPid).map(ProcessHandle::isAlive).orElse(false)),
                    probe::assertStopped);
            probe.assertRepeatedCloseSafe();
        } finally {
            probe.rescueAndRecord();
        }
    }

    @Test
    void partialStartupKeepsCleanupFailureSuppressedUnderOriginalCause() throws Exception {
        StartupFailure probe = new StartupFailure(true, true);
        try {
            Exception actual = assertThrows(Exception.class, () -> new OwnedMysqlServer(probe));
            assertAll(
                    () -> assertSame(probe.failure, actual),
                    () -> assertEquals(1, actual.getSuppressed().length),
                    () -> assertTrue(java.util.Arrays.stream(actual.getSuppressed()).anyMatch(IOException.class::isInstance)),
                    () -> assertFalse(probe.process.isAlive()),
                    () -> assertFalse(ProcessHandle.of(probe.process.pid()).map(ProcessHandle::isAlive).orElse(false)),
                    () -> assertThrows(SQLException.class, () -> DriverManager.getConnection(probe.server.url(), "root", "")));
            Files.delete(probe.server.directory.resolve("lifecycle.json"));
            probe.assertRepeatedCloseSafe();
        } finally {
            probe.rescueAndRecord();
        }
    }

    @Test
    void scenarioFailureStillClosesOnlyItsOwnedChild() throws Exception {
        OwnedMysqlServer server = new OwnedMysqlServer();
        long pid = server.pid();
        assertThrows(IllegalStateException.class, () -> {
            try (server) {
                throw new IllegalStateException("Expected scenario failure");
            }
        });
        assertFalse(server.isAlive());
        assertFalse(ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false));
        assertTrue(Files.isDirectory(server.directory.resolve("data")));
        assertTrue(Files.isRegularFile(server.directory.resolve("lifecycle.json")));
        server.close();
        assertEquals(2, server.lifecycle.size(), "Repeated close must not stop any additional process");
    }

    @Test
    void onlyOwnedChildStopsAndSameDataReturnsAtSamePort() throws Exception {
        OwnedMysqlServer server = new OwnedMysqlServer();
        try (server) {
            long originalPid = server.pid();
            assertNotEquals(3307, server.port);
            assertTrue(server.isAlive());
            assertThrows(IllegalStateException.class, server::start);
            try (var connection = DriverManager.getConnection(server.url(), "root", "");
                 var statement = connection.createStatement()) {
                statement.execute("CREATE DATABASE owned_lifecycle");
                statement.execute("CREATE TABLE owned_lifecycle.retained (id INT PRIMARY KEY)");
                statement.execute("INSERT INTO owned_lifecycle.retained VALUES (17)");
            }
            server.stop();
            assertFalse(server.isAlive());
            assertFalse(ProcessHandle.of(originalPid).map(ProcessHandle::isAlive).orElse(false));
            assertThrows(java.sql.SQLException.class, () -> DriverManager.getConnection(server.url(), "root", ""));
            server.start();
            assertNotEquals(originalPid, server.pid());
            try (var connection = DriverManager.getConnection(server.url(), "root", "");
                 var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT id FROM owned_lifecycle.retained")) {
                assertTrue(rows.next());
                assertEquals(17, rows.getInt(1));
                assertFalse(rows.next());
            }
        }
        assertFalse(server.isAlive());
        assertTrue(Files.isDirectory(server.directory.resolve("data")), "Retain owned data for diagnosis");
        assertTrue(Files.isRegularFile(server.directory.resolve("lifecycle.json")));
        assertEquals(4, server.lifecycle.size());
    }

    private static final class StartupFailure implements OwnedMysqlServer.StartupProbe {
        private final IOException failure = new IOException("Deterministic failure before helper readiness");
        private final boolean failDiagnostics;
        private boolean armed;
        private OwnedMysqlServer server;
        private Process process;

        private StartupFailure(boolean armed, boolean failDiagnostics) {
            this.armed = armed;
            this.failDiagnostics = failDiagnostics;
        }

        @Override
        public void afterSpawn(OwnedMysqlServer server, Process process) throws Exception {
            this.server = server;
            this.process = process;
            if (!armed) {
                return;
            }
            // Wait on the actual endpoint, then remove the PID file before helper validation.
            // This avoids racing mysqld's PID creation or relying on a startup timing sleep.
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            boolean connected = false;
            while (process.isAlive() && System.nanoTime() < deadline) {
                try (var connection = DriverManager.getConnection(server.url(), "root", "")) {
                    connected = connection.isValid(1);
                    if (connected) {
                        break;
                    }
                } catch (SQLException unavailable) {
                    TimeUnit.MILLISECONDS.sleep(25);
                }
            }
            assertTrue(connected, "Real owned child must reach its random endpoint before injected failure");
            assertEquals(process.pid(), Long.parseLong(Files.readString(server.directory.resolve("server.pid")).trim()));
            Files.delete(server.directory.resolve("server.pid"));
            assertTrue(process.isAlive());
            assertFalse(Files.exists(server.directory.resolve("server.pid")));
            if (failDiagnostics) {
                Files.createDirectory(server.directory.resolve("lifecycle.json"));
            }
            throw failure;
        }

        private void assertStopped() throws Exception {
            assertAll(
                    () -> assertFalse(process.isAlive(), "Failed startup must stop its exact spawned child"),
                    () -> assertFalse(ProcessHandle.of(process.pid()).map(ProcessHandle::isAlive).orElse(false)),
                    () -> assertThrows(SQLException.class, () -> DriverManager.getConnection(server.url(), "root", "")),
                    () -> assertTrue(Files.isRegularFile(server.directory.resolve("lifecycle.json"))));
        }

        private void assertRepeatedCloseSafe() throws Exception {
            int eventCount = server.lifecycle.size();
            server.close();
            server.close();
            assertEquals(eventCount, server.lifecycle.size(), "Repeated close must not target another process");
            assertStopped();
        }

        private void rescueAndRecord() throws Exception {
            if (process == null) {
                return;
            }
            boolean leakedBeforeRescue = process.isAlive();
            // RED runs also clean only the actual Process captured at this helper's spawn boundary.
            if (leakedBeforeRescue) {
                process.destroyForcibly();
                assertTrue(process.waitFor(10, TimeUnit.SECONDS), "Exact test-owned child must exit during rescue");
            }
            Files.writeString(server.directory.resolve("regression-cleanup.json"),
                    dev.asteria.common.json.Json.write(Map.of(
                            "pid", process.pid(), "port", server.port, "directory", server.directory.toString(),
                            "leakedBeforeRescue", leakedBeforeRescue, "aliveAfterRescue", process.isAlive(),
                            "failure", failure.toString(), "suppressedCount", failure.getSuppressed().length)));
        }
    }
}
