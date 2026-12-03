package dev.asteria.remote;

import dev.asteria.common.thread.NamedThreads;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/** Maintains one explicitly configured outbound TCP connection; never replays requests. */
public final class RpcClient implements AutoCloseable {
    private final InetSocketAddress address;
    private final RpcHandler handler;
    private final long reconnectMillis;
    private final RpcResources resources = new RpcResources();
    private final ConnectionManager connections = new ConnectionManager();
    private final EventLoopGroup io = new NioEventLoopGroup(1, new NamedThreads("rpc-io"));
    private volatile boolean closed;
    private boolean started;
    private volatile Channel connecting;

    public RpcClient(InetSocketAddress address, RpcHandler handler, Duration reconnectInterval) {
        this.address = Objects.requireNonNull(address);
        this.handler = Objects.requireNonNull(handler);
        reconnectMillis = Objects.requireNonNull(reconnectInterval).toMillis();
        if (reconnectMillis <= 0) {
            close();
            throw new IllegalArgumentException("Reconnect interval must be at least one millisecond");
        }
    }

    /** Starts asynchronous connection attempts; use connection() to observe availability. */
    public synchronized void start() {
        if (started || closed) {
            throw new IllegalStateException("Client already started or closed");
        }
        started = true;
        connect();
    }

    private void connect() {
        if (closed) {
            return;
        }
        ChannelFuture attempt = new Bootstrap().group(io).channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 1000)
                .option(ChannelOption.TCP_NODELAY, true)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline().addLast(new MessageDecoder(), new MessageEncoder(),
                                new RpcChannelHandler(resources, connections, handler));
                    }
                }).connect(address);
        connecting = attempt.channel();
        attempt.addListener(result -> {
            if (closed) {
                attempt.channel().close();
            } else if (result.isSuccess()) {
                attempt.channel().closeFuture().addListener(ignored -> reconnect());
            } else {
                reconnect();
            }
        });
    }

    private void reconnect() {
        if (!closed) {
            io.next().schedule(this::connect, reconnectMillis, TimeUnit.MILLISECONDS);
        }
    }

    public Optional<Connection> connection() {
        return connections.snapshot().stream().filter(Connection::isOpen).findFirst();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        connections.close();
        Channel channel = connecting;
        if (channel != null) {
            channel.close();
        }
        io.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
        resources.close();
    }
}
