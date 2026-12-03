package dev.asteria.test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Raw loopback TCP partition affecting only the datasource explicitly routed through it. */
final class DatabaseTcpProxy implements AutoCloseable {
    private final ServerSocket listener;
    private final int targetPort;
    private final Set<Socket> sockets = new HashSet<>();
    private final ExecutorService threads = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "database-fault-proxy");
        thread.setDaemon(true);
        return thread;
    });
    private boolean blocked;
    private boolean closed;

    DatabaseTcpProxy(int targetPort) throws IOException {
        if (targetPort <= 0 || targetPort > 65535) {
            throw new IllegalArgumentException("Invalid loopback target port");
        }
        this.targetPort = targetPort;
        listener = new ServerSocket(0, 32, InetAddress.getByName("127.0.0.1"));
        threads.submit(this::accept);
    }

    int getPort() {
        return listener.getLocalPort();
    }

    synchronized void block() {
        blocked = true;
        closeSockets();
    }

    synchronized void resume() {
        if (closed) {
            throw new IllegalStateException("Proxy is closed");
        }
        blocked = false;
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket client = listener.accept();
                synchronized (this) {
                    if (closed || blocked) {
                        client.close();
                        continue;
                    }
                    Socket upstream = new Socket();
                    try {
                        upstream.connect(new InetSocketAddress("127.0.0.1", targetPort), 1000);
                        sockets.add(client);
                        sockets.add(upstream);
                        threads.submit(() -> pump(client, upstream));
                        threads.submit(() -> pump(upstream, client));
                    } catch (IOException unavailable) {
                        client.close();
                        upstream.close();
                    }
                }
            } catch (IOException unavailable) {
                if (!listener.isClosed()) {
                    throw new IllegalStateException("Datasource proxy listener failed", unavailable);
                }
            }
        }
    }

    private void pump(Socket from, Socket to) {
        try {
            from.getInputStream().transferTo(to.getOutputStream());
        } catch (IOException disconnected) {
            // Socket closure is the deliberately injected fault and also the normal EOF path.
        } finally {
            synchronized (this) {
                closeSocket(from);
                closeSocket(to);
                sockets.remove(from);
                sockets.remove(to);
            }
        }
    }

    private void closeSockets() {
        sockets.forEach(DatabaseTcpProxy::closeSocket);
        sockets.clear();
    }

    private static void closeSocket(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Closing an already disconnected owned socket is idempotent.
        }
    }

    @Override
    public void close() throws Exception {
        synchronized (this) {
            closed = true;
            blocked = true;
            listener.close();
            closeSockets();
        }
        threads.shutdownNow();
        if (!threads.awaitTermination(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Datasource proxy threads did not exit");
        }
    }
}
