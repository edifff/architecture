package ru.archlabs.chat.api;

import java.util.concurrent.CompletableFuture;

import ru.archlabs.proto.messaging.ChatCommand;
import ru.archlabs.proto.messaging.ChatReply;

/**
 * Asynchronous Kafka request/reply transport.
 */
public interface CommandBus extends AutoCloseable {
    /**
     * Submits a command and returns the future reply.
     *
     * @param command command
     * @return reply future
     */
    CompletableFuture<ChatReply> submit(ChatCommand command);

    /**
     * Removes a pending request after a timeout.
     *
     * @param requestId request id
     */
    void cancel(String requestId);

    @Override
    void close();
}
