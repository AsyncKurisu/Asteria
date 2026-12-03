package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/** Heartbeat acceptance; rejection requires the caller to inspect its registration. */
public final class HeartbeatAck implements Payload {

    private final boolean accepted;

    private final String message;

    @JsonCreator
    public HeartbeatAck(
            @JsonProperty(value = "accepted", required = true) boolean accepted,
            @JsonProperty(value = "message") String message) {
        this.accepted = accepted;
        this.message = message;
    }

    public boolean isAccepted() {
        return accepted;
    }

    public String getMessage() {
        return message;
    }
}
