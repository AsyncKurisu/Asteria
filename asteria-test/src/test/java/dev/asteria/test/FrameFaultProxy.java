package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.MessageType;
import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.remote.FrameCodec;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/** Loopback TCP proxy that observes and selectively discards complete protocol frames. */
public final class FrameFaultProxy implements AutoCloseable {
    public enum Direction {
        WORKER_TO_BROKER,
        BROKER_TO_WORKER
    }

    public static final class Frame {
        private final Direction direction;
        private final MessageType type;
        private final long requestId;
        private final long connectionId;
        private final JsonNode payload;
        private final MessageType requestType;
        private final boolean dropped;
        private final long observedAtNanos;
        private final JsonNode requestPayload;

        private Frame(Direction direction, MessageType type, long requestId, long connectionId,
                      JsonNode payload, MessageType requestType, boolean dropped, JsonNode requestPayload) {
            this.direction = direction;
            this.type = type;
            this.requestId = requestId;
            this.connectionId = connectionId;
            this.payload = payload;
            this.requestType = requestType;
            this.dropped = dropped;
            this.observedAtNanos = System.nanoTime();
            this.requestPayload = requestPayload;
        }

        public Direction getDirection() {
            return direction;
        }

        public MessageType getType() {
            return type;
        }

        public long getRequestId() {
            return requestId;
        }

        public long getConnectionId() {
            return connectionId;
        }

        public JsonNode getPayload() {
            return payload.deepCopy();
        }

        public MessageType getRequestType() {
            return requestType;
        }

        public boolean isDropped() {
            return dropped;
        }

        public long getObservedAtNanos() {
            return observedAtNanos;
        }

        public JsonNode getRequestPayload() {
            return requestPayload == null ? null : requestPayload.deepCopy();
        }

    }

    private final ServerSocket listener;
    private final int targetPort;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final List<Frame> observations = new CopyOnWriteArrayList<>();
    private final List<Throwable> failures = new CopyOnWriteArrayList<>();
    private final AtomicLong connectionSequence = new AtomicLong();
    private final Set<Thread> pumps = ConcurrentHashMap.newKeySet();
    private final Thread acceptThread;
    private volatile Predicate<Frame> dropPredicate = frame -> false;
    private volatile boolean blocked;
    private volatile boolean closed;

    public FrameFaultProxy(int targetPort) throws IOException {
        this.targetPort = targetPort;
        listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        acceptThread = new Thread(this::accept, "frame-proxy-accept");
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    public int getPort() {
        return listener.getLocalPort();
    }

    public void setDropPredicate(Predicate<Frame> predicate) {
        dropPredicate = java.util.Objects.requireNonNull(predicate);
    }

    public void setBlocked(boolean blocked) {
        this.blocked = blocked;
    }

    public List<Frame> snapshot() {
        return List.copyOf(observations);
    }

    public List<Throwable> failures() {
        return List.copyOf(failures);
    }

    public void closeConnections() {
        for (Socket socket : new ArrayList<>(sockets)) {
            closeSocket(socket);
        }
    }

    private void accept() {
        while (!closed) {
            Socket worker = null;
            try {
                worker = listener.accept();
                Socket broker;
                try {
                    broker = new Socket(InetAddress.getLoopbackAddress(), targetPort);
                } catch (ConnectException unavailable) {
                    // The Broker may be restarting; a later Worker connection can retry.
                    closeSocket(worker);
                    continue;
                }
                sockets.add(worker);
                sockets.add(broker);
                long connectionId = connectionSequence.incrementAndGet();
                Map<Long, Frame> requests = new ConcurrentHashMap<>();
                Socket accepted = worker;
                startThread(() -> forward(accepted, broker, connectionId, Direction.WORKER_TO_BROKER, requests),
                        "frame-proxy-up");
                startThread(() -> forward(broker, accepted, connectionId, Direction.BROKER_TO_WORKER, requests),
                        "frame-proxy-down");
            } catch (IOException failure) {
                if (worker != null) {
                    closeSocket(worker);
                }
                if (closed) {
                    return;
                }
                failures.add(failure);
            }
        }
    }

    private void forward(Socket source, Socket destination, long connectionId, Direction direction,
                         Map<Long, Frame> requests) {
        try {
            DataInputStream input = new DataInputStream(source.getInputStream());
            DataOutputStream output = new DataOutputStream(destination.getOutputStream());
            while (!closed) {
                int magic = input.readInt();
                int version = input.readUnsignedByte();
                MessageType type = MessageType.fromCode(input.readUnsignedByte());
                long requestId = input.readLong();
                int length = input.readInt();
                if (magic != FrameCodec.MAGIC || length <= 0 || length > ProtocolMessage.MAX_PAYLOAD_BYTES) {
                    throw new IOException("Invalid protocol frame");
                }
                byte[] bytes = input.readNBytes(length);
                if (bytes.length != length) {
                    throw new EOFException();
                }
                JsonNode body = Json.read(new String(bytes, java.nio.charset.StandardCharsets.UTF_8), JsonNode.class);
                Frame request = type == MessageType.REPORT_ACK || type == MessageType.LEASE_RENEW_ACK
                        ? requests.get(requestId) : null;
                MessageType requestType = request == null ? null : request.type;
                Frame candidate = new Frame(direction, type, requestId, connectionId, body, requestType, false,
                        request == null ? null : request.payload);
                if (direction == Direction.WORKER_TO_BROKER && (type == MessageType.TASK_STARTED
                        || type == MessageType.TASK_SUCCESS || type == MessageType.TASK_FAILED
                        || type == MessageType.TASK_STOPPED || type == MessageType.LEASE_RENEW)) {
                    requests.put(requestId, candidate);
                }
                boolean dropped = blocked || dropPredicate.test(candidate);
                observations.add(new Frame(direction, type, requestId, connectionId, body, requestType, dropped,
                        request == null ? null : request.payload));
                if (!dropped) {
                    output.writeInt(magic);
                    output.writeByte(version);
                    output.writeByte(type.code());
                    output.writeLong(requestId);
                    output.writeInt(length);
                    output.write(bytes);
                    output.flush();
                }
            }
        } catch (EOFException | SocketException ignored) {
            // A disconnected endpoint ends both pumps; the listener still accepts reconnects.
        } catch (IOException | RuntimeException failure) {
            failures.add(failure);
        } finally {
            sockets.remove(source);
            sockets.remove(destination);
            closeSocket(source);
            closeSocket(destination);
        }
    }

    private void closeSocket(Socket socket) {
        try {
            socket.close();
        } catch (IOException failure) {
            failures.add(failure);
        }
    }

    private void startThread(Runnable task, String name) {
        Thread thread = new Thread(() -> {
            try {
                task.run();
            } finally {
                pumps.remove(Thread.currentThread());
            }
        }, name);
        thread.setDaemon(true);
        pumps.add(thread);
        thread.start();
    }

    private void awaitThread(Thread thread) throws IOException {
        try {
            thread.join(5000);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while closing frame proxy", failure);
        }
        if (thread.isAlive()) {
            throw new IOException("Frame proxy thread did not stop: " + thread.getName());
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        listener.close();
        awaitThread(acceptThread);
        closeConnections();
        for (Thread pump : new ArrayList<>(pumps)) {
            awaitThread(pump);
        }
    }
}
