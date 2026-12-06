package ru.archlabs.chat.chat;

import ru.archlabs.proto.messaging.AckPersist;
import ru.archlabs.proto.messaging.MessagePersist;
import ru.archlabs.proto.messaging.NotificationPersist;
import ru.archlabs.proto.messaging.UserStateEvent;

/**
 * Publishes asynchronous persistence records.
 */
public interface PersistencePublisher {
    /**
     * Publishes a user-state record.
     *
     * @param key user key
     * @param event event
     */
    void user(String key, UserStateEvent event);

    /**
     * Publishes a message record.
     *
     * @param key sender key
     * @param event event
     */
    void message(String key, MessagePersist event);

    /**
     * Publishes a notification record.
     *
     * @param key recipient key
     * @param event event
     */
    void notification(String key, NotificationPersist event);

    /**
     * Publishes an acknowledgement record.
     *
     * @param key recipient key
     * @param event event
     */
    void ack(String key, AckPersist event);
}
