package ru.archlabs.chat.api;

import java.util.function.Consumer;

import ru.archlabs.chat.domain.Message;

/**
 * Local SSE subscription source fed by {@code chat.events}.
 */
public interface EventStream extends AutoCloseable {
    /**
     * Registers a listener for one user.
     *
     * @param user user name
     * @param listener listener
     * @return subscription handle
     */
    AutoCloseable subscribe(String user, Consumer<Message> listener);

    @Override
    void close();
}
