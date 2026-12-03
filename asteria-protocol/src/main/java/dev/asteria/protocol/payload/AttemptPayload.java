package dev.asteria.protocol.payload;

/** Identifies one physical attempt of a stable logical task execution. */
public interface AttemptPayload extends Payload {
    String getTaskId();

    String getExecutionId();

    int getAttemptNo();

    String getFencingToken();
}
