package dev.asteria.remote;

import dev.asteria.protocol.ProtocolMessage;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/** Encodes a validated M1 message as a TCP frame. */
public final class MessageEncoder extends MessageToByteEncoder<ProtocolMessage> {
    @Override
    protected void encode(ChannelHandlerContext context, ProtocolMessage message, ByteBuf output) {
        FrameCodec.encode(message, output);
    }
}
