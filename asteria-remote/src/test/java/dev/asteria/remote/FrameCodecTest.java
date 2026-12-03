package dev.asteria.remote;

import dev.asteria.protocol.*;
import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.DispatchAck;
import io.netty.buffer.*;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class FrameCodecTest {
    private static final ProtocolMessage MESSAGE =
            new ProtocolMessage(3, MessageType.DISPATCH_ACK, 7, new DispatchAck("t", "550e8400-e29b-41d4-a716-446655440000", 1, "1", true, "中文"));

    @Test
    void everySplitPointRetainsInputUntilACompleteFrameArrives() {
        EmbeddedChannel encoder = new EmbeddedChannel(new MessageEncoder());
        assertTrue(encoder.writeOutbound(MESSAGE));
        ByteBuf encoded = encoder.readOutbound();
        byte[] bytes = new byte[encoded.readableBytes()];
        encoded.readBytes(bytes);
        encoded.release();
        encoder.finishAndReleaseAll();
        for (int split = 1; split < bytes.length; split++) {
            EmbeddedChannel decoder = new EmbeddedChannel(new MessageDecoder());
            try {
                assertFalse(decoder.writeInbound(Unpooled.wrappedBuffer(bytes, 0, split)));
                assertNull(decoder.readInbound());
                assertTrue(decoder.writeInbound(Unpooled.wrappedBuffer(bytes, split, bytes.length - split)));
                assertEquals(Json.tree(MESSAGE), Json.tree((ProtocolMessage) decoder.readInbound()));
                assertNull(decoder.readInbound());
            } finally {
                decoder.finishAndReleaseAll();
            }
        }
    }

    @Test
    void decodingCoalescedFramesUsesCurrentReaderIndex() {
        EmbeddedChannel encoder = new EmbeddedChannel(new MessageEncoder());
        encoder.writeOutbound(MESSAGE, MESSAGE, MESSAGE);
        ByteBuf joined = Unpooled.buffer();
        for (int i = 0; i < 3; i++) {
            ByteBuf part = encoder.readOutbound();
            joined.writeBytes(part);
            part.release();
        }
        encoder.finishAndReleaseAll();
        EmbeddedChannel decoder = new EmbeddedChannel(new MessageDecoder());
        try {
            assertTrue(decoder.writeInbound(joined));
            for (int i = 0; i < 3; i++) {
                assertEquals(Json.tree(MESSAGE), Json.tree((ProtocolMessage) decoder.readInbound()));
            }
            assertNull(decoder.readInbound());
        } finally {
            decoder.finishAndReleaseAll();
        }
    }
}
