package dev.asteria.remote;

import dev.asteria.protocol.ProtocolMessage;
import dev.asteria.protocol.payload.Payload;
import java.util.concurrent.CompletionStage;

/** Invoked on the endpoint's bounded business pool, never on an I/O EventLoop. */
@FunctionalInterface
public interface RpcHandler {
    CompletionStage<? extends Payload> handle(Connection connection, ProtocolMessage request) throws Exception;
}
