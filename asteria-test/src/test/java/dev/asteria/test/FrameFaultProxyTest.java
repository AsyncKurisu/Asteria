package dev.asteria.test;

import dev.asteria.protocol.MessageType;
import dev.asteria.remote.FrameCodec;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.ServerSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class FrameFaultProxyTest {
    @Test
    void dropsSelectedFrameAndPreservesRequestCorrelation() throws Exception {
        try (ServerSocket target = new ServerSocket(0);
             FrameFaultProxy proxy = new FrameFaultProxy(target.getLocalPort());
             Socket client = new Socket("127.0.0.1", proxy.getPort());
             Socket server = target.accept()) {
            client.setSoTimeout(300);
            server.setSoTimeout(1000);
            proxy.setDropPredicate(frame -> frame.getType() == MessageType.REPORT_ACK
                    && frame.getRequestType() == MessageType.TASK_SUCCESS);
            write(client, MessageType.TASK_STARTED, 41, "{\"executionId\":\"e\",\"attemptNo\":2}");
            assertFrame(server, MessageType.TASK_STARTED, 41, "{\"executionId\":\"e\",\"attemptNo\":2}");
            write(server, MessageType.REPORT_ACK, 41, "{\"accepted\":true}");
            assertFrame(client, MessageType.REPORT_ACK, 41, "{\"accepted\":true}");
            write(client, MessageType.TASK_SUCCESS, 42, "{\"executionId\":\"e\",\"attemptNo\":2}");
            assertFrame(server, MessageType.TASK_SUCCESS, 42, "{\"executionId\":\"e\",\"attemptNo\":2}");
            write(server, MessageType.REPORT_ACK, 42, "{\"accepted\":false}");
            assertThrows(java.net.SocketTimeoutException.class, () -> client.getInputStream().read());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (proxy.snapshot().size() < 4 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(4, proxy.snapshot().size());
            assertEquals(MessageType.TASK_STARTED, proxy.snapshot().get(1).getRequestType());
            assertFalse(proxy.snapshot().get(1).isDropped());
            assertEquals(MessageType.TASK_SUCCESS, proxy.snapshot().get(3).getRequestType());
            assertTrue(proxy.snapshot().get(3).isDropped());
            assertFalse(proxy.snapshot().get(3).getPayload().path("accepted").asBoolean());
        }
    }

    private static void write(Socket socket, MessageType type, long requestId, String json) throws Exception {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        DataOutputStream out = new DataOutputStream(socket.getOutputStream());
        out.writeInt(FrameCodec.MAGIC);
        out.writeByte(3);
        out.writeByte(type.code());
        out.writeLong(requestId);
        out.writeInt(body.length);
        out.write(body);
        out.flush();
    }

    @Test
    void acceptsNewConnectionAfterTargetTemporarilyRefuses() throws Exception {
        int targetPort;
        try (ServerSocket reserved = new ServerSocket(0)) {
            targetPort = reserved.getLocalPort();
        }
        try (FrameFaultProxy proxy = new FrameFaultProxy(targetPort);
             Socket first = new Socket("127.0.0.1", proxy.getPort())) {
            first.setSoTimeout(3000);
            assertEquals(-1, first.getInputStream().read());
            assertTrue(proxy.failures().isEmpty());
            try (ServerSocket target = new ServerSocket()) {
                target.setReuseAddress(true);
                target.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), targetPort));
                target.setSoTimeout(3000);
                try (Socket client = new Socket("127.0.0.1", proxy.getPort());
                     Socket server = target.accept()) {
                    server.setSoTimeout(3000);
                    write(client, MessageType.HEARTBEAT, 99, "{\"workerId\":\"A\"}");
                    assertFrame(server, MessageType.HEARTBEAT, 99, "{\"workerId\":\"A\"}");
                }
            }
        }
    }

    @Test
    void exposesPredicateFailureAfterClosingConnections() throws Exception {
        try (ServerSocket target = new ServerSocket(0);
             FrameFaultProxy proxy = new FrameFaultProxy(target.getLocalPort());
             Socket client = new Socket("127.0.0.1", proxy.getPort());
             Socket server = target.accept()) {
            proxy.setDropPredicate(frame -> {
                throw new IllegalStateException("predicate failure");
            });
            write(client, MessageType.HEARTBEAT, 1, "{}");
            server.setSoTimeout(3000);
            assertEquals(-1, server.getInputStream().read());
            proxy.close();
            assertTrue(proxy.failures().stream().anyMatch(failure ->
                    failure instanceof IllegalStateException && failure.getMessage().equals("predicate failure")));
        }
    }

    private static void assertFrame(Socket socket, MessageType type, long requestId, String json) throws Exception {
        DataInputStream in = new DataInputStream(socket.getInputStream());
        assertEquals(FrameCodec.MAGIC, in.readInt());
        assertEquals(3, in.readUnsignedByte());
        assertEquals(type.code(), in.readUnsignedByte());
        assertEquals(requestId, in.readLong());
        byte[] expected = json.getBytes(StandardCharsets.UTF_8);
        assertEquals(expected.length, in.readInt());
        assertArrayEquals(expected, in.readNBytes(expected.length));
    }
}
