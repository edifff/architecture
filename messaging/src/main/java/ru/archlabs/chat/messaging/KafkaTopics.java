package ru.archlabs.chat.messaging;

/**
 * Topic names shared by the API, chat workers and storage consumers.
 */
public final class KafkaTopics {
    public static final String COMMANDS = "chat.commands";
    public static final String REPLIES = "chat.replies";
    public static final String EVENTS = "chat.events";
    public static final String USERS = "chat.users";
    public static final String PERSIST_MESSAGES = "chat.persist.messages";
    public static final String PERSIST_NOTIFICATIONS = "chat.persist.notifications";
    public static final String ACKS = "chat.acks";
    public static final int PARTITIONS = 3;

    private KafkaTopics() {
    }
}
