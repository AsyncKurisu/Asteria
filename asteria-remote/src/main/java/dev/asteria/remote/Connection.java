package dev.asteria.remote;

import dev.asteria.protocol.*;
import dev.asteria.protocol.payload.Payload;
import io.netty.channel.Channel;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;

/** One TCP connection. Closing it never replays or migrates outstanding requests. */
public final class Connection implements AutoCloseable {
    private final Channel channel;
    private final PendingRequestRegistry pending;
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    private final AtomicLong sequence = new AtomicLong();

    Connection(Channel channel, RpcResources resources) {
        this.channel = channel;
        pending = new PendingRequestRegistry(resources.deadlines, resources.completions);
        channel.closeFuture().addListener(ignored -> closed.complete(null));
    }

    /** Sends once and returns a future completed outside the Netty EventLoop. */
    public CompletableFuture<ProtocolMessage> request(MessageType type, Payload payload, Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        MessageType expected = Replies.expected(type);
        if (!isOpen()) {
            return CompletableFuture.failedFuture(new java.nio.channels.ClosedChannelException());
        }
        long id = sequence.incrementAndGet();
        ProtocolMessage request = new ProtocolMessage(ProtocolMessage.CURRENT_VERSION, type, id, payload);
        CompletableFuture<ProtocolMessage> future = pending.register(id, expected, timeout);
        channel.writeAndFlush(request).addListener(result -> {
            if (!result.isSuccess()) {
                pending.fail(id, result.cause());
            }
        });
        return future;
    }

    void receive(ProtocolMessage response) {
        pending.receive(response);
    }

    void reply(ProtocolMessage request, Payload payload) {
        ProtocolMessage reply = new ProtocolMessage(ProtocolMessage.CURRENT_VERSION,
                Replies.expected(request.getType()), request.getRequestId(), payload);
        channel.writeAndFlush(reply).addListener(result -> {
            if (!result.isSuccess()) {
                close();
            }
        });
    }

    void disconnected() {
        pending.close();
    }

    /** Completes once the underlying channel has actually closed. */
    public CompletionStage<Void> whenClosed() {
        return closed.minimalCompletionStage();
    }

    public boolean isOpen() {
        return channel.isActive();
    }

    public SocketAddress remoteAddress() {
        return channel.remoteAddress();
    }

    public int pendingCount() {
        return pending.size();
    }

    Channel channel() {
        return channel;
    }

    @Override
    public void close() {
        pending.close();
        channel.close();
    }
}
