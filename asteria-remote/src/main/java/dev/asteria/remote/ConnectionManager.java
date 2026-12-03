package dev.asteria.remote;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import io.netty.channel.ChannelId;

/** Tracks channels only. It contains no Worker identities, registration or discovery. */
public final class ConnectionManager implements AutoCloseable {
    private final ConcurrentMap<ChannelId, Connection> connections = new ConcurrentHashMap<>();
    private boolean closed;

    synchronized void add(Connection connection) {
        if (closed) {
            connection.close();
        } else {
            connections.put(connection.channel().id(), connection);
        }
    }

    void remove(Connection connection) {
        connections.remove(connection.channel().id(), connection);
    }

    public int size() {
        return connections.size();
    }

    public List<Connection> snapshot() {
        return List.copyOf(connections.values());
    }

    @Override
    public synchronized void close() {
        closed = true;
        snapshot().forEach(Connection::close);
        connections.clear();
    }
}
