package ru.archlabs.chat.chat;

import ru.archlabs.proto.messaging.ChatEvent;

/**
 * Publishes live chat events for the API-owned SSE stream.
 */
public interface EventPublisher {
    /**
     * Publishes an event.
     *
     * @param key user key
     * @param event event
     */
    void publish(String key, ChatEvent event);
}
