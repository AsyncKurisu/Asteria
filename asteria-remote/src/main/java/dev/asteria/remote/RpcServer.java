package dev.asteria.remote;

import dev.asteria.common.thread.NamedThreads;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** A TCP listener whose accepted connections support both request directions. */
public final class RpcServer implements AutoCloseable {
    private final InetSocketAddress bindAddress;
    private final RpcHandler handler;
    private final ConnectionManager connections = new ConnectionManager();
    private final RpcResources resources = new RpcResources();
    private final EventLoopGroup acceptors = new NioEventLoopGroup(1, new NamedThreads("rpc-accept"));
    private final EventLoopGroup io = new NioEventLoopGroup(1, new NamedThreads("rpc-io"));
    private Channel listener;
    private boolean closed;

    public RpcServer(InetSocketAddress bindAddress, RpcHandler handler) {
        this.bindAddress = Objects.requireNonNull(bindAddress);
        this.handler = Objects.requireNonNull(handler);
    }

    /** Binds synchronously; failure closes owned resources and is propagated. */
    public synchronized void start() {
        if (closed || listener != null) {
            throw new IllegalStateException("Server already started or closed");
        }
        try {
            ChannelFuture binding = new ServerBootstrap().group(acceptors, io).channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_REUSEADDR, true)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel channel) {
                            channel.pipeline().addLast(new MessageDecoder(), new MessageEncoder(),
                                    new RpcChannelHandler(resources, connections, handler));
                        }
                    }).bind(bindAddress).awaitUninterruptibly();
            listener = binding.channel();
            if (!binding.isSuccess()) {
                throw new IllegalStateException("RPC listener could not bind to " + bindAddress, binding.cause());
            }
        } catch (RuntimeException exception) {
            close();
            throw exception;
        }
    }

    public synchronized InetSocketAddress address() {
        if (listener == null) {
            throw new IllegalStateException("Server has not bound");
        }
        return (InetSocketAddress) listener.localAddress();
    }

    public ConnectionManager connections() {
        return connections;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (listener != null) {
            listener.close().syncUninterruptibly();
        }
        connections.close();
        acceptors.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
        io.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
        resources.close();
    }
}
