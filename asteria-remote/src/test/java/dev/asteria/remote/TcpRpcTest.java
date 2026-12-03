package dev.asteria.remote;

import dev.asteria.common.json.Json;
import dev.asteria.protocol.*;
import dev.asteria.protocol.payload.*;
import org.junit.jupiter.api.Test;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class TcpRpcTest {
    @Test
    void correlatesLeaseRenewalAckOnRealTcpConnection() throws Exception {
        String executionId = "550e8400-e29b-41d4-a716-446655440000";
        RpcHandler renewals = (connection, message) -> {
            assertEquals(MessageType.LEASE_RENEW, message.getType());
            LeaseRenew renewal = (LeaseRenew) message.getPayload();
            return CompletableFuture.completedFuture(new LeaseRenewAck(renewal.getTaskId(),
                    renewal.getExecutionId(), renewal.getAttemptNo(), renewal.getFencingToken(),
                    renewal.getRenewSeq(), ReportDisposition.APPLIED,
                    java.time.Instant.parse("2026-10-29T10:00:30Z"), 20000L, null));
        };
        try (RpcServer server = server(renewals); RpcClient client = client(server.address(), ECHO)) {
            await(() -> client.connection().isPresent());
            Connection connection = client.connection().orElseThrow();
            ProtocolMessage response = connection.request(MessageType.LEASE_RENEW,
                    new LeaseRenew("j", "t", "w", executionId, 2, "9223372036854775807", 3), TIMEOUT)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(MessageType.LEASE_RENEW_ACK, response.getType());
            assertTrue(response.getRequestId() > 0);
            LeaseRenewAck ack = (LeaseRenewAck) response.getPayload();
            assertEquals(executionId, ack.getExecutionId());
            assertEquals("9223372036854775807", ack.getFencingToken());
            assertEquals(3, ack.getRenewSeq());
            assertEquals(20000L, ack.getRemainingLeaseMillis());
            assertEquals(MessageType.LEASE_RENEW_ACK, Replies.expected(MessageType.LEASE_RENEW));
            assertTrue(Replies.isResponse(MessageType.LEASE_RENEW_ACK));
            await(() -> connection.pendingCount() == 0);
        }
    }

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final RpcHandler ECHO = (connection, message) ->
            CompletableFuture.completedFuture(new DispatchAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", true,
                    ((DispatchTask) message.getPayload()).getTaskId()));

    private static DispatchTask task(String id) {
        return new DispatchTask("job", id, "550e8400-e29b-41d4-a716-446655440000", 1, "handler", null, 1000, null, "1", 30000L, java.time.Instant.now().plusSeconds(30));
    }

    private static RpcServer server(RpcHandler handler) {
        RpcServer server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), handler);
        server.start();
        return server;
    }

    private static RpcClient client(InetSocketAddress address, RpcHandler handler) {
        RpcClient client = new RpcClient(address, handler, Duration.ofMillis(50));
        client.start();
        return client;
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "condition did not become true");
    }

    @Test
    void supportsConcurrentBidirectionalRequestsWithIndependentIds() throws Exception {
        try (RpcServer server = server(ECHO); RpcClient client = client(server.address(), ECHO)) {
            await(() -> client.connection().isPresent() && server.connections().size() == 1);
            Connection outbound = client.connection().orElseThrow();
            Connection inbound = server.connections().snapshot().get(0);
            ExecutorService callers = Executors.newFixedThreadPool(8);
            try {
                List<Future<ProtocolMessage>> calls = new ArrayList<>();
                for (int i = 0; i < 400; i++) {
                    final String id = Integer.toString(i);
                    final Connection connection = i % 2 == 0 ? outbound : inbound;
                    calls.add(callers.submit(() -> connection.request(MessageType.DISPATCH_TASK, task(id), TIMEOUT)
                            .get(5, TimeUnit.SECONDS)));
                }
                Set<Long> clientIds = new HashSet<>();
                Set<Long> serverIds = new HashSet<>();
                for (int i = 0; i < calls.size(); i++) {
                    ProtocolMessage response = calls.get(i).get(8, TimeUnit.SECONDS);
                    assertEquals(Integer.toString(i), ((DispatchAck) response.getPayload()).getMessage());
                    assertTrue((i % 2 == 0 ? clientIds : serverIds).add(response.getRequestId()));
                }
                assertTrue(clientIds.contains(1L) && serverIds.contains(1L));
                await(() -> outbound.pendingCount() == 0 && inbound.pendingCount() == 0);
            } finally {
                callers.shutdownNow();
            }
        }
    }

    @Test
    void handlesCoalescedAndFragmentedFramesOnRealSocket() throws Exception {
        try (RpcServer server = server(ECHO); Socket socket = new Socket()) {
            socket.connect(server.address());
            socket.setSoTimeout(5000);
            byte[] first = frame(11, task("one"));
            byte[] second = frame(12, task("two"));
            socket.getOutputStream().write(concat(first, second));
            Set<Long> ids = Set.of(read(socket).getRequestId(), read(socket).getRequestId());
            assertEquals(Set.of(11L, 12L), ids);
            byte[] fragmented = frame(13, task("three"));
            for (int offset = 0; offset < fragmented.length; offset += 3) {
                socket.getOutputStream().write(fragmented, offset, Math.min(3, fragmented.length - offset));
                socket.getOutputStream().flush();
            }
            assertEquals(13, read(socket).getRequestId());
        }
    }

    @Test
    void rejectsMalformedHeadersBeforeWaitingForBody() throws Exception {
        try (RpcServer server = server(ECHO)) {
            for (int variant = 0; variant < 8; variant++) {
                byte[] header = ByteBuffer.allocate(18).putInt(FrameCodec.MAGIC).put((byte) ProtocolMessage.CURRENT_VERSION)
                        .put((byte) MessageType.DISPATCH_TASK.code()).putLong(1).putInt(10).array();
                ByteBuffer buffer = ByteBuffer.wrap(header);
                switch (variant) {
                    case 0 -> buffer.putInt(0, 0);
                    case 1 -> buffer.put(4, (byte) 1);
                    case 2 -> buffer.put(5, (byte) 127);
                    case 3 -> buffer.putLong(6, 0);
                    case 4 -> buffer.putInt(14, -1);
                    case 5 -> buffer.putInt(14, ProtocolMessage.MAX_PAYLOAD_BYTES + 1);
                    case 6 -> buffer.putInt(14, 0);
                    case 7 -> buffer.put(4, (byte) 2);
                }
                try (Socket socket = new Socket()) {
                    socket.connect(server.address());
                    socket.setSoTimeout(3000);
                    socket.getOutputStream().write(header);
                    assertEquals(-1, socket.getInputStream().read());
                }
            }
        }
    }

    @Test
    void malformedJsonAndUtf8CloseTheConnection() throws Exception {
        try (RpcServer server = server(ECHO)) {
            for (byte[] body : List.of("{broken".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    new byte[]{(byte) 0xc3, 0x28})) {
                try (Socket socket = new Socket()) {
                    socket.connect(server.address());
                    socket.setSoTimeout(3000);
                    byte[] header = ByteBuffer.allocate(18).putInt(FrameCodec.MAGIC).put((byte) ProtocolMessage.CURRENT_VERSION)
                            .put((byte) 5).putLong(1).putInt(body.length).array();
                    socket.getOutputStream().write(concat(header, body));
                    assertEquals(-1, socket.getInputStream().read());
                }
            }
        }
    }

    @Test
    void timeoutCancellationAndDisconnectRemovePendingWithoutReplay() throws Exception {
        AtomicInteger received = new AtomicInteger();
        RpcHandler never = (connection, message) -> {
            received.incrementAndGet();
            return new CompletableFuture<>();
        };
        try (RpcServer server = server(never); RpcClient client = client(server.address(), ECHO)) {
            await(() -> client.connection().isPresent());
            Connection old = client.connection().orElseThrow();
            var timed = old.request(MessageType.DISPATCH_TASK, task("timeout"), Duration.ofMillis(80));
            assertInstanceOf(TimeoutException.class,
                    assertThrows(ExecutionException.class, () -> timed.get(3, TimeUnit.SECONDS)).getCause());
            await(() -> old.pendingCount() == 0);
            var cancelled = old.request(MessageType.DISPATCH_TASK, task("cancel"), TIMEOUT);
            await(() -> received.get() == 2);
            cancelled.cancel(false);
            await(() -> old.pendingCount() == 0);
            var disconnected = old.request(MessageType.DISPATCH_TASK, task("disconnect"), TIMEOUT);
            await(() -> received.get() == 3);
            server.connections().snapshot().get(0).close();
            assertThrows(ExecutionException.class, () -> disconnected.get(3, TimeUnit.SECONDS));
            await(() -> client.connection().filter(c -> c != old).isPresent());
            assertEquals(0, old.pendingCount());
            assertEquals(3, received.get());
            var next = client.connection().orElseThrow().request(
                    MessageType.DISPATCH_TASK, task("new"), Duration.ofMillis(100));
            assertThrows(ExecutionException.class, () -> next.get(3, TimeUnit.SECONDS));
            assertEquals(4, received.get());
            client.close();
            assertTrue(client.connection().isEmpty());
            await(() -> server.connections().size() == 0);
        }
    }

    @Test
    void reconnectsAfterInitialConnectionRefusal() throws Exception {
        int port;
        try (ServerSocket reservation = new ServerSocket(0)) {
            port = reservation.getLocalPort();
        }
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", port);
        try (RpcClient client = client(address, ECHO)) {
            try (RpcServer server = new RpcServer(address, ECHO)) {
                server.start();
                await(() -> client.connection().isPresent());
                var response = client.connection().orElseThrow()
                        .request(MessageType.DISPATCH_TASK, task("connected"), TIMEOUT).get(5, TimeUnit.SECONDS);
                assertEquals("connected", ((DispatchAck) response.getPayload()).getMessage());
            }
        }
    }

    @Test
    void handlersAndFutureCallbacksRunOutsideEventLoop() throws Exception {
        AtomicReference<String> handlerThread = new AtomicReference<>();
        CompletableFuture<Payload> responseGate = new CompletableFuture<>();
        RpcHandler handler = (connection, message) -> {
            handlerThread.set(Thread.currentThread().getName());
            return responseGate;
        };
        try (RpcServer server = server(handler); RpcClient client = client(server.address(), ECHO)) {
            await(() -> client.connection().isPresent());
            CompletableFuture<String> callbackThread = new CompletableFuture<>();
            client.connection().orElseThrow().request(MessageType.DISPATCH_TASK, task("thread"), TIMEOUT)
                    .thenAccept(message -> callbackThread.complete(Thread.currentThread().getName()));
            await(() -> handlerThread.get() != null);
            responseGate.complete(new DispatchAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", true, "thread"));
            assertTrue(callbackThread.get(5, TimeUnit.SECONDS).startsWith("rpc-completion-"));
            assertTrue(handlerThread.get().startsWith("rpc-business-"));
        }
    }

    @Test
    void lateAndDuplicateRepliesDoNotCompleteAnotherRequest() throws Exception {
        try (ServerSocket peer = new ServerSocket(0);
             RpcClient client = client(new InetSocketAddress("127.0.0.1", peer.getLocalPort()), ECHO);
             Socket socket = peer.accept()) {
            socket.setSoTimeout(5000);
            await(() -> client.connection().isPresent());
            Connection connection = client.connection().orElseThrow();
            var old = connection.request(MessageType.DISPATCH_TASK, task("old"), Duration.ofMillis(100));
            ProtocolMessage oldRequest = read(socket);
            assertThrows(ExecutionException.class, () -> old.get(3, TimeUnit.SECONDS));
            var current = connection.request(MessageType.DISPATCH_TASK, task("current"), TIMEOUT);
            ProtocolMessage currentRequest = read(socket);
            byte[] late = response(oldRequest.getRequestId(), MessageType.DISPATCH_ACK, new DispatchAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", true, "late"));
            socket.getOutputStream().write(concat(late, late));
            socket.getOutputStream().write(response(currentRequest.getRequestId(),
                    MessageType.DISPATCH_ACK, new DispatchAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", true, "current")));
            assertEquals("current", ((DispatchAck) current.get(5, TimeUnit.SECONDS).getPayload()).getMessage());
            await(() -> connection.pendingCount() == 0);
        }
    }

    @Test
    void wrongResponseTypeFailsRequestAndClosesConnection() throws Exception {
        try (ServerSocket peer = new ServerSocket(0);
             RpcClient client = client(new InetSocketAddress("127.0.0.1", peer.getLocalPort()), ECHO);
             Socket socket = peer.accept()) {
            socket.setSoTimeout(5000);
            await(() -> client.connection().isPresent());
            Connection connection = client.connection().orElseThrow();
            var pending = connection.request(MessageType.DISPATCH_TASK, task("wrong"), TIMEOUT);
            long id = read(socket).getRequestId();
            socket.getOutputStream().write(response(id, MessageType.HEARTBEAT_ACK, new HeartbeatAck(true, null)));
            assertInstanceOf(IllegalArgumentException.class,
                    assertThrows(ExecutionException.class, () -> pending.get(3, TimeUnit.SECONDS)).getCause());
            assertEquals(-1, socket.getInputStream().read());
            assertEquals(0, connection.pendingCount());
        }
    }

    @Test
    void blockedBusinessHandlerDoesNotBlockTheIoLoop() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RpcHandler blocking = (connection, message) -> {
            if (((DispatchTask) message.getPayload()).getTaskId().equals("blocked")) {
                entered.countDown();
                release.await(5, TimeUnit.SECONDS);
            }
            return ECHO.handle(connection, message);
        };
        try (RpcServer server = server(blocking); RpcClient client = client(server.address(), ECHO)) {
            await(() -> client.connection().isPresent());
            Connection connection = client.connection().orElseThrow();
            var blocked = connection.request(MessageType.DISPATCH_TASK, task("blocked"), TIMEOUT);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            try {
                var fast = connection.request(MessageType.DISPATCH_TASK, task("fast"), TIMEOUT);
                assertEquals("fast", ((DispatchAck) fast.get(2, TimeUnit.SECONDS).getPayload()).getMessage());
            } finally {
                release.countDown();
            }
            blocked.get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void validatesExactPayloadBoundaryOnRealTcpAndDiscardsTruncatedFrame() throws Exception {
        AtomicInteger invoked = new AtomicInteger();
        RpcHandler counted = (connection, message) -> {
            invoked.incrementAndGet();
            return ECHO.handle(connection, message);
        };
        try (RpcServer server = server(counted)) {
            java.time.Instant leaseExpireAt = java.time.Instant.parse("2026-10-30T10:00:30Z");
            int overhead = Json.writeBytes(new DispatchTask("job", "limit", "550e8400-e29b-41d4-a716-446655440000", 1, "handler", Json.tree(""), 1000, null, "1", 30000L, leaseExpireAt)).length;
            var exact = new DispatchTask("job", "limit", "550e8400-e29b-41d4-a716-446655440000", 1, "handler",
                    Json.tree("x".repeat(ProtocolMessage.MAX_PAYLOAD_BYTES - overhead)), 1000, null, "1", 30000L, leaseExpireAt);
            assertEquals(ProtocolMessage.MAX_PAYLOAD_BYTES, Json.writeBytes(exact).length);
            try (Socket socket = new Socket()) {
                socket.connect(server.address());
                socket.setSoTimeout(5000);
                socket.getOutputStream().write(frame(1, exact));
                assertEquals("limit", ((DispatchAck) read(socket).getPayload()).getMessage());
                byte[] truncated = frame(2, task("truncated"));
                socket.getOutputStream().write(truncated, 0, truncated.length - 1);
            }
            await(() -> server.connections().size() == 0);
            assertEquals(1, invoked.get());
        }
    }

    @Test
    void bindFailureAndEndpointCloseLeaveNoConnectionsOrRequests() throws Exception {
        try (RpcServer server = server((connection, message) -> new CompletableFuture<>());
             RpcClient client = client(server.address(), ECHO);
             RpcServer conflicting = new RpcServer(server.address(), ECHO)) {
            assertThrows(RuntimeException.class, conflicting::start);
            await(() -> client.connection().isPresent());
            Connection connection = client.connection().orElseThrow();
            var pending = connection.request(MessageType.DISPATCH_TASK, task("close"), TIMEOUT);
            client.close();
            assertThrows(ExecutionException.class, () -> pending.get(2, TimeUnit.SECONDS));
            assertEquals(0, connection.pendingCount());
            assertThrows(ExecutionException.class, () -> connection
                    .request(MessageType.DISPATCH_TASK, task("after-close"), TIMEOUT).get(2, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class, client::start);
            await(() -> server.connections().size() == 0);
        }
    }

    @Test
    void handlerFailureClosesConnectionAndCompletesOutstandingFuture() throws Exception {
        try (RpcServer server = server((connection, message) -> {
            throw new IOException("handler failed");
        }); RpcClient client = client(server.address(), ECHO)) {
            await(() -> client.connection().isPresent());
            Connection connection = client.connection().orElseThrow();
            var result = connection.request(MessageType.DISPATCH_TASK, task("fail"), TIMEOUT);
            assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
            await(() -> !connection.isOpen() && connection.pendingCount() == 0);
        }
    }

    private static byte[] response(long id, MessageType type, Payload payload) {
        byte[] body = Json.writeBytes(payload);
        return concat(ByteBuffer.allocate(18).putInt(FrameCodec.MAGIC).put((byte) ProtocolMessage.CURRENT_VERSION)
                .put((byte) type.code()).putLong(id).putInt(body.length).array(), body);
    }

    private static byte[] frame(long id, Payload payload) {
        byte[] body = Json.writeBytes(payload);
        return concat(ByteBuffer.allocate(18).putInt(FrameCodec.MAGIC).put((byte) ProtocolMessage.CURRENT_VERSION)
                .put((byte) 5).putLong(id).putInt(body.length).array(), body);
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] result = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, result, a.length, b.length);
        return result;
    }

    private static ProtocolMessage read(Socket socket) throws IOException {
        DataInputStream input = new DataInputStream(socket.getInputStream());
        assertEquals(FrameCodec.MAGIC, input.readInt());
        int version = input.readUnsignedByte();
        MessageType type = MessageType.fromCode(input.readUnsignedByte());
        long id = input.readLong();
        int length = input.readInt();
        return new ProtocolMessage(version, type, id, Json.read(input.readNBytes(length), type.payloadType()));
    }
}
