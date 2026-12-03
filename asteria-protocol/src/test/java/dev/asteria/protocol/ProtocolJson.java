package dev.asteria.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;

/**
 * Test fixture for the original M1 JSON model assertions.
 * Production uses the fixed TCP header and payload JSON in FrameCodec; this
 * envelope representation is not an alternative supported wire protocol.
 */
final class ProtocolJson {
    private ProtocolJson() {
    }

    public static String write(ProtocolMessage message) {
        return Json.write(java.util.Objects.requireNonNull(message, "message"));
    }

    public static ProtocolMessage read(String json) {
        JsonNode root = Json.read(json, JsonNode.class);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("Message must be an object");
        }
        JsonNode version = root.get("version");
        JsonNode requestId = root.get("requestId");
        JsonNode type = root.get("type");
        JsonNode payload = root.get("payload");
        if (version == null || !version.isIntegralNumber() || !version.canConvertToInt()
                || requestId == null || !requestId.isIntegralNumber() || !requestId.canConvertToLong()
                || type == null || !type.isTextual() || payload == null || !payload.isObject()) {
            throw new IllegalArgumentException("Invalid or missing message header/payload");
        }
        if (version.intValue() != ProtocolMessage.CURRENT_VERSION) {
            throw new IllegalArgumentException("Unsupported protocol version");
        }
        MessageType messageType = MessageType.valueOf(type.textValue());
        if (Json.writeBytes(payload).length > ProtocolMessage.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("Payload exceeds 1 MiB");
        }
        return new ProtocolMessage(version.intValue(), messageType, requestId.longValue(),
                Json.convert(payload, messageType.payloadType()));
    }
}
