package dev.asteria.protocol.payload;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/** Registration decision; accepted responses identify the application and Broker. */
public final class RegisterAck implements Payload {

    private final boolean accepted;

    private final String message;

    private final String appId;

    private final String brokerId;

    @JsonCreator
    public RegisterAck(
            @JsonProperty(value = "accepted", required = true) boolean accepted,
            @JsonProperty(value = "message") String message,
            @JsonProperty(value = "appId") String appId,
            @JsonProperty(value = "brokerId") String brokerId) {
        if (accepted) {
            Fields.text(appId, "appId");
            Fields.text(brokerId, "brokerId");
        }
        this.accepted = accepted;
        this.message = message;
        this.appId = appId;
        this.brokerId = brokerId;
    }

    public boolean isAccepted() {
        return accepted;
    }

    public String getMessage() {
        return message;
    }

    public String getAppId() {
        return appId;
    }

    public String getBrokerId() {
        return brokerId;
    }
}
