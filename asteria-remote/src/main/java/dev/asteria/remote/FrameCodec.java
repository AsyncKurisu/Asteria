package dev.asteria.remote;

import dev.asteria.common.json.Json;
import dev.asteria.protocol.*;
import io.netty.buffer.ByteBuf;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/** Shared fixed-header frame rules. No stream state is held here. */
public final class FrameCodec {
    public static final int MAGIC = 0x41535452;
    public static final int HEADER_BYTES = 18;

    private FrameCodec() {
    }

    static void encode(ProtocolMessage message, ByteBuf target) {
        byte[] body = Json.writeBytes(message.getPayload());
        checkLength(body.length);
        target.writeInt(MAGIC);
        target.writeByte(message.getVersion());
        target.writeByte(message.getType().code());
        target.writeLong(message.getRequestId());
        target.writeInt(body.length);
        target.writeBytes(body);
    }

    static void checkLength(int length) {
        if (length <= 0 || length > ProtocolMessage.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("Invalid RPC body length: " + length);
        }
    }

    static ProtocolMessage decode(int version, MessageType type, long requestId, byte[] body) {
        try {
            String json = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(body)).toString();
            return new ProtocolMessage(version, type, requestId, Json.read(json, type.payloadType()));
        } catch (CharacterCodingException exception) {
            throw new IllegalArgumentException("Malformed UTF-8 body", exception);
        }
    }
}
