package dev.asteria.remote;

import dev.asteria.protocol.MessageType;

/** M1 request/ACK pairs; this is not a service registry. */
final class Replies {
    private Replies() {
    }

    static MessageType expected(MessageType request) {
        return switch (request) {
            case REGISTER -> MessageType.REGISTER_ACK;
            case HEARTBEAT -> MessageType.HEARTBEAT_ACK;
            case DISPATCH_TASK -> MessageType.DISPATCH_ACK;
            case CANCEL_TASK -> MessageType.CANCEL_RESULT;
            case LEASE_RENEW -> MessageType.LEASE_RENEW_ACK;
            case TASK_STARTED, TASK_SUCCESS, TASK_FAILED, TASK_STOPPED -> MessageType.REPORT_ACK;
            default -> throw new IllegalArgumentException("Response type cannot initiate a request");
        };
    }

    static boolean isResponse(MessageType type) {
        return switch (type) {
            case REGISTER_ACK, HEARTBEAT_ACK, DISPATCH_ACK, CANCEL_RESULT, REPORT_ACK, LEASE_RENEW_ACK -> true;
            default -> false;
        };
    }
}
