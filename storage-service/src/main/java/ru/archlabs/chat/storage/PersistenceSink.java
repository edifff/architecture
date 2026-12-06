package ru.archlabs.chat.storage;

import java.time.Instant;

import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.Notification;

/**
 * Sink for asynchronous persistence records.
 */
public interface PersistenceSink {
    /**
     * Applies the latest user state.
     *
     * @param user user state
     */
    void mergeUser(ChatUser user);

    /**
     * Inserts a message unless its id already exists.
     *
     * @param message message
     */
    void insertMessageIfAbsent(Message message);

    /**
     * Inserts a notification unless its id already exists.
     *
     * @param notification notification
     */
    void insertNotificationIfAbsent(Notification notification);

    /**
     * Marks a notification delivered.
     *
     * @param notificationId notification id
     * @param at delivery time
     */
    void markNotificationDelivered(long notificationId, Instant at);

    /**
     * Clears presence before replaying the compacted user topic.
     */
    void resetOnlineUsers();
}
