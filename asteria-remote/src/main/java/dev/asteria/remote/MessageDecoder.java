package dev.asteria.remote;

import dev.asteria.protocol.*;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.CorruptedFrameException;
import java.util.List;

/** Per-channel decoder; partial input never advances the reader index. */
public final class MessageDecoder extends ByteToMessageDecoder {
    @Override
    protected void decode(ChannelHandlerContext context, ByteBuf input, List<Object> output) {
        if (input.readableBytes() < FrameCodec.HEADER_BYTES) {
            return;
        }
        int start = input.readerIndex();
        try {
            if (input.getInt(start) != FrameCodec.MAGIC) {
                throw new IllegalArgumentException("Invalid RPC magic");
            }
            int version = input.getUnsignedByte(start + 4);
            if (version != ProtocolMessage.CURRENT_VERSION) {
                throw new IllegalArgumentException("Unsupported RPC version");
            }
            MessageType type = MessageType.fromCode(input.getUnsignedByte(start + 5));
            long requestId = input.getLong(start + 6);
            if (requestId <= 0) {
                throw new IllegalArgumentException("Invalid requestId");
            }
            int length = input.getInt(start + 14);
            FrameCodec.checkLength(length);
            if (input.readableBytes() < FrameCodec.HEADER_BYTES + length) {
                return;
            }
            input.skipBytes(FrameCodec.HEADER_BYTES);
            byte[] body = new byte[length];
            input.readBytes(body);
            output.add(FrameCodec.decode(version, type, requestId, body));
        } catch (IllegalArgumentException | NullPointerException exception) {
            context.close();
            throw new CorruptedFrameException("Invalid RPC frame", exception);
        }
    }
}
