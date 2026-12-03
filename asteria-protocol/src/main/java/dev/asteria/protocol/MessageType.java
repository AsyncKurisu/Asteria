package dev.asteria.protocol;

import dev.asteria.protocol.payload.*;

/** Stable wire codes; declaration order is not used as a wire identifier. */
public enum MessageType {
    REGISTER(1, Register.class),
    REGISTER_ACK(2, RegisterAck.class),
    HEARTBEAT(3, Heartbeat.class),
    HEARTBEAT_ACK(4, HeartbeatAck.class),
    DISPATCH_TASK(5, DispatchTask.class),
    DISPATCH_ACK(6, DispatchAck.class),
    TASK_STARTED(7, TaskStarted.class),
    TASK_SUCCESS(8, TaskSuccess.class),
    TASK_FAILED(9, TaskFailed.class),
    CANCEL_TASK(10, CancelTask.class),
    CANCEL_RESULT(11, CancelResult.class),
    TASK_STOPPED(12, TaskStopped.class),
    REPORT_ACK(13, ReportAck.class),
    LEASE_RENEW(14, LeaseRenew.class),
    LEASE_RENEW_ACK(15, LeaseRenewAck.class);

    private final int code;
    private final Class<? extends Payload> payloadType;

    MessageType(int code, Class<? extends Payload> payloadType) {
        this.code = code;
        this.payloadType = payloadType;
    }

    public int code() {
        return code;
    }

    public Class<? extends Payload> payloadType() {
        return payloadType;
    }

    public static MessageType fromCode(int code) {
        for (MessageType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unsupported message type code: " + code);
    }
}
