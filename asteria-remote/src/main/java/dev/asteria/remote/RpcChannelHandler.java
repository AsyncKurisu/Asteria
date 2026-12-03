package dev.asteria.remote;

import dev.asteria.protocol.ProtocolMessage;
import io.netty.channel.*;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;

final class RpcChannelHandler extends SimpleChannelInboundHandler<ProtocolMessage> {
    private final RpcResources resources;
    private final ConnectionManager manager;
    private final RpcHandler handler;
    private Connection connection;

    RpcChannelHandler(RpcResources resources, ConnectionManager manager, RpcHandler handler) {
        this.resources = resources;
        this.manager = manager;
        this.handler = handler;
    }

    @Override
    public void channelActive(ChannelHandlerContext context) {
        connection = new Connection(context.channel(), resources);
        manager.add(connection);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext context, ProtocolMessage message) {
        if (Replies.isResponse(message.getType())) {
            connection.receive(message);
            return;
        }
        try {
            resources.business.execute(() -> {
                if (!connection.isOpen()) {
                    return;
                }
                try {
                    Objects.requireNonNull(handler.handle(connection, message), "handler result")
                            .whenComplete((payload, failure) -> {
                                if (failure != null) {
                                    connection.close();
                                    return;
                                }
                                try {
                                    connection.reply(message, payload);
                                } catch (RuntimeException exception) {
                                    connection.close();
                                }
                            });
                } catch (Exception exception) {
                    connection.close();
                }
            });
        } catch (RejectedExecutionException exception) {
            connection.close();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) {
        if (connection != null) {
            connection.disconnected();
            manager.remove(connection);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable failure) {
        context.close();
    }
}
