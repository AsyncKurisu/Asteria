package dev.asteria.test;

import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class JvmPauseTest {
    @Test
    void acknowledgedHeldEntryLeavesIndependentLaneRunningAndCloseResumesTarget() throws Exception {
        try (LaneChild child = new LaneChild(false)) {
            JvmPause pause = JvmPause.attach(child.port);
            try (pause) {
                pause.holdMethod(Lanes.class.getName(), "checkpoint");
                pause.awaitHeldMethod("checkpoint", Duration.ofSeconds(5));
                long bodies = Files.size(child.directory.resolve("bodies"));
                long independent = Files.size(child.directory.resolve("independent"));
                awaitSize(child.directory.resolve("independent"), independent + 5);
                assertEquals(bodies, Files.size(child.directory.resolve("bodies")),
                        "Acknowledged target entry must stay held while the independent lane advances");
                pause.close();
                awaitSize(child.directory.resolve("bodies"), bodies + 1);
            }
            assertDoesNotThrow(pause::close);
        }
    }

    @Test
    void heldEntryAcknowledgementWaitsUntilInflightInvocationHasExited() throws Exception {
        try (LaneChild child = new LaneChild(true);
             JvmPause pause = JvmPause.attach(child.port)) {
            pause.holdMethod(Lanes.class.getName(), "checkpoint");
            assertEquals(1, Files.size(child.directory.resolve("bodies")));
            assertEquals(0, Files.size(child.directory.resolve("completed")),
                    "The original target invocation must still be inside its body");
            Files.createFile(child.directory.resolve("allow-first-exit"));
            pause.awaitHeldMethod("checkpoint", Duration.ofSeconds(5));
            assertEquals(1, Files.size(child.directory.resolve("completed")),
                    "The in-flight invocation must complete before the next entry is acknowledged");
            assertEquals(1, Files.size(child.directory.resolve("bodies")),
                    "The acknowledged next invocation must not enter its body");
            long independent = Files.size(child.directory.resolve("independent"));
            awaitSize(child.directory.resolve("independent"), independent + 5);
            assertEquals(1, Files.size(child.directory.resolve("bodies")));
            pause.close();
            awaitSize(child.directory.resolve("bodies"), 2);
        }
    }

    private static void awaitSize(Path marker, long minimum) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (Files.exists(marker) && Files.size(marker) >= minimum) {
                return;
            }
            Thread.sleep(20);
        }
        fail("Child marker did not reach " + minimum + ": " + marker);
    }

    private static final class LaneChild implements AutoCloseable {
        private final Path directory = Files.createTempDirectory("jdi-held-lanes");
        private final int port = ProcessPorts.allocate();
        private final Process process;

        private LaneChild(boolean holdFirstBody) throws Exception {
            process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:" + port,
                    "-cp", System.getProperty("java.class.path"), Lanes.class.getName(),
                    directory.toString(), Boolean.toString(holdFirstBody))
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            try {
                awaitSize(directory.resolve("bodies"), 1);
                awaitSize(directory.resolve("independent"), 1);
            } catch (Exception | AssertionError failure) {
                close();
                throw failure;
            }
        }

        @Override
        public void close() throws Exception {
            process.destroyForcibly();
            assertTrue(process.waitFor(10, java.util.concurrent.TimeUnit.SECONDS),
                    () -> "Child did not exit: " + process.pid());
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    public static final class Lanes {
        private static Path directory;
        private static boolean holdFirstBody;
        private static int calls;

        public static void main(String[] args) throws Exception {
            directory = Path.of(args[0]);
            holdFirstBody = Boolean.parseBoolean(args[1]);
            Files.createFile(directory.resolve("completed"));
            Thread independent = new Thread(() -> {
                try {
                    while (true) {
                        Files.writeString(directory.resolve("independent"), "x",
                                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
                        Thread.sleep(20);
                    }
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }, "independent-lane");
            independent.setDaemon(true);
            independent.start();
            while (true) {
                checkpoint();
                Thread.sleep(20);
            }
        }

        private static void checkpoint() throws Exception {
            Files.writeString(directory.resolve("bodies"), "x",
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
            if (++calls == 1 && holdFirstBody) {
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (!Files.exists(directory.resolve("allow-first-exit"))) {
                    if (System.nanoTime() >= deadline) {
                        throw new AssertionError("Parent did not release the first in-flight invocation");
                    }
                    Thread.sleep(20);
                }
            }
            Files.writeString(directory.resolve("completed"), "x", java.nio.file.StandardOpenOption.APPEND);
        }
    }

    @Test
    void methodBarrierStopsAllThreadsAtRequestedEntry() throws Exception {
        int port = ProcessPorts.allocate();
        Path marker = Files.createTempFile("jdi-method-barrier", ".txt");
        Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:" + port,
                "-cp", System.getProperty("java.class.path"), Counter.class.getName(), marker.toString())
                .redirectErrorStream(true).start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (Files.size(marker) == 0 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertTrue(Files.size(marker) > 0, "child did not start");
            try (JvmPause pause = JvmPause.attach(port)) {
                assertThrows(IllegalArgumentException.class,
                        () -> pause.breakAtMethod(Counter.class.getName(), "checkpoint", "(J)V"));
                pause.breakAtMethod(Counter.class.getName(), "checkpoint", "()V");
                pause.awaitMethod("checkpoint", Duration.ofSeconds(5));
                long size = Files.size(marker);
                Thread.sleep(150);
                assertEquals(size, Files.size(marker), "All child threads must stop at the method barrier");
                pause.resume();
            }
        } finally {
            child.destroyForcibly();
            child.waitFor();
            Files.deleteIfExists(marker);
        }
    }

    @Test
    void suspendsAndResumesActualChildJvm() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        Path marker = Files.createTempFile("jdi-pause", ".txt");
        Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:" + port,
                "-cp", System.getProperty("java.class.path"), Counter.class.getName(), marker.toString())
                .redirectErrorStream(true).start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (Files.size(marker) == 0 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertTrue(Files.size(marker) > 0, "child did not start");
            JvmPause pause = JvmPause.attach(port);
            try (pause) {
                pause.suspend();
                long size = Files.size(marker);
                Thread.sleep(250);
                assertEquals(size, Files.size(marker), "suspended VM continued writing");
            }
            assertDoesNotThrow(pause::close);
            long pausedSize = Files.size(marker);
            deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (Files.size(marker) == pausedSize && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertTrue(Files.size(marker) > pausedSize, "close did not resume the VM");
        } finally {
            child.destroyForcibly();
            child.waitFor();
            Files.deleteIfExists(marker);
        }
    }

    public static final class Counter {
        private static void checkpoint(int unused) {
            throw new AssertionError("The child never enters the overload with a parameter");
        }

        public static void main(String[] args) throws Exception {
            Path marker = Path.of(args[0]);
            while (true) {
                checkpoint();
                Files.writeString(marker, "x", java.nio.file.StandardOpenOption.APPEND);
                Thread.sleep(20);
            }
        }

        private static void checkpoint() {
            // A deterministic child-process debugger target with no production dependencies.
        }
    }
}
