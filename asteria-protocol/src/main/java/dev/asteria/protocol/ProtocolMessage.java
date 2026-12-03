package dev.asteria.protocol;

import dev.asteria.common.json.Json;
import dev.asteria.protocol.payload.Payload;
import java.util.Objects;

/**
 * Versioned message contract. Request IDs correlate one connection's request/response,
 * and are never execution identities or retry attempt identifiers.
 */
public final class ProtocolMessage {
    public static final int CURRENT_VERSION = 3;
    public static final int MAX_PAYLOAD_BYTES = 1024 * 1024;

    private final int version;

    private final MessageType type;

    private final long requestId;

    private final Payload payload;

    public ProtocolMessage(
            int version,
            MessageType type,
            long requestId,
            Payload payload) {
        if (version != CURRENT_VERSION) {
            throw new IllegalArgumentException("Unsupported protocol version: " + version);
        }
        if (requestId <= 0) {
            throw new IllegalArgumentException("requestId must be positive");
        }
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(payload, "payload");
        if (!type.payloadType().isInstance(payload)) {
            throw new IllegalArgumentException("Payload does not match message type");
        }
        if (Json.writeBytes(payload).length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("Payload exceeds 1 MiB");
        }
        this.version = version;
        this.type = type;
        this.requestId = requestId;
        this.payload = payload;
    }

    public int getVersion() {
        return version;
    }

    public MessageType getType() {
        return type;
    }

    public long getRequestId() {
        return requestId;
    }

    public Payload getPayload() {
        return payload;
    }

    /** UTF-8 size of the serialized body, excluding envelope/header fields. */
    public int payloadSize() {
        return Json.writeBytes(payload).length;
    }
}
