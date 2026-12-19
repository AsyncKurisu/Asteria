package dev.asteria.storage;

import java.sql.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import javax.sql.DataSource;

/** Exclusive stable Broker identity, held by a dedicated MySQL session. */
public final class BrokerIdentityLock implements AutoCloseable {
    private final Connection connection;
    private final String name;
    private boolean closed;
    private final java.util.concurrent.atomic.AtomicLong requested = new java.util.concurrent.atomic.AtomicLong();
    private long answered;
    private boolean valid;

    public BrokerIdentityLock(DataSource source, String brokerId) {
        JdbcBucketStore.validateId(brokerId);
        Connection opened = null;
        try {
            name = "asteria:broker:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(brokerId.getBytes(StandardCharsets.UTF_8))).substring(0, 48);
            opened = source.getConnection();
            opened.setNetworkTimeout(Runnable::run, 2000);
            try (PreparedStatement statement = opened.prepareStatement("SELECT GET_LOCK(?, 0)")) {
                statement.setQueryTimeout(2);
                statement.setString(1, name);
                try (ResultSet result = statement.executeQuery()) {
                    result.next();
                    if (result.getInt(1) != 1) {
                        throw new IllegalStateException("Broker identity already active: " + brokerId);
                    }
                }
            }
            connection = opened;
        } catch (Exception failure) {
            if (opened != null) {
                try {
                    opened.close();
                } catch (SQLException ignored) {
                    // Acquisition failed; best-effort connection cleanup.
                }
            }
            throw new IllegalStateException("Cannot acquire Broker identity: " + brokerId, failure);
        }
    }

    /** Checks session ownership without waiting for lock acquisition. */
    public boolean isValid() {
        long ticket = requested.incrementAndGet();
        synchronized (this) {
            if (closed) {
                return false;
            }
            if (ticket > answered) {
                // Only callers already waiting BEFORE this query may share its answer. A request
                // arriving during the round trip (including a pre-commit check) needs a new probe.
                long batch = requested.get();
                valid = probe();
                answered = batch;
            }
            return valid;
        }
    }

    private boolean probe() {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT IS_USED_LOCK(?) = CONNECTION_ID()")) {
            statement.setQueryTimeout(2);
            statement.setString(1, name);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        } catch (SQLException failure) {
            return false;
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try (PreparedStatement statement = connection.prepareStatement("SELECT RELEASE_LOCK(?)")) {
            statement.setQueryTimeout(2);
            statement.setString(1, name);
            statement.execute();
        } catch (SQLException ignored) {
            // A pooled close may merely return the session. Abort it if release cannot be confirmed.
            try {
                connection.abort(Runnable::run);
            } catch (SQLException abortFailure) {
                // The datasource is also closed at Broker shutdown; never reactivate this identity.
            }
        } finally {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // Session is already unusable.
            }
        }
    }
}
