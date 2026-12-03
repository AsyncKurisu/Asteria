package dev.asteria.test;

import org.junit.jupiter.api.Test;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class DatabaseFaultFacilitiesTest {
    @Test
    void databaseProxyClosesExistingRejectsNewAndResumesOnlyNewConnections() throws Exception {
        var echo = Executors.newCachedThreadPool();
        try (ServerSocket server = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));
             DatabaseTcpProxy proxy = new DatabaseTcpProxy(server.getLocalPort())) {
            echo.submit(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket socket = server.accept();
                        echo.submit(() -> {
                            try (socket) {
                                int value;
                                while ((value = socket.getInputStream().read()) >= 0) {
                                    socket.getOutputStream().write(value);
                                    socket.getOutputStream().flush();
                                }
                            } catch (java.io.IOException closed) {
                                // Partition closes this owned socket.
                            }
                        });
                    } catch (java.io.IOException closed) {
                        return;
                    }
                }
            });
            try (Socket original = connect(proxy)) {
                roundtrip(original, 17);
                proxy.block();
                assertClosed(original);
                try (Socket rejected = connect(proxy)) {
                    assertClosed(rejected);
                }
                proxy.resume();
                assertClosed(original);
                try (Socket resumed = connect(proxy)) {
                    roundtrip(resumed, 29);
                }
            }
        } finally {
            echo.shutdownNow();
            assertTrue(echo.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void proxyRejectsInvalidTargetAndClosedResume() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new DatabaseTcpProxy(0));
        DatabaseTcpProxy proxy = new DatabaseTcpProxy(12345);
        proxy.close();
        assertThrows(IllegalStateException.class, proxy::resume);
    }

    private static Socket connect(DatabaseTcpProxy proxy) throws Exception {
        Socket socket = new Socket("127.0.0.1", proxy.getPort());
        socket.setSoTimeout(1000);
        return socket;
    }

    private static void roundtrip(Socket socket, int value) throws Exception {
        socket.getOutputStream().write(value);
        socket.getOutputStream().flush();
        assertEquals(value, socket.getInputStream().read());
    }

    private static void assertClosed(Socket socket) {
        assertDoesNotThrow(() -> {
            try {
                assertEquals(-1, socket.getInputStream().read(), "Blocked connection must close, not stall");
            } catch (SocketException reset) {
                // TCP reset is an equally conclusive closed transport.
            }
        }, "Partition must close the socket within its read deadline");
    }
}
