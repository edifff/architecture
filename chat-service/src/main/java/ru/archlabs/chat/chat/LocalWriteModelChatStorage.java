package ru.archlabs.chat.chat;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import ru.archlabs.chat.domain.ChatNotFoundException;
import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.MessageIds;
import ru.archlabs.chat.domain.Notification;
import ru.archlabs.chat.storage.ChatStorage;
import ru.archlabs.proto.messaging.AckPersist;
import ru.archlabs.proto.messaging.MessagePersist;
import ru.archlabs.proto.messaging.NotificationPersist;
import ru.archlabs.proto.messaging.UserStateEvent;

/**
 * Chat storage adapter whose writes are Kafka events and whose reads use storage.
 */
public final class LocalWriteModelChatStorage implements ChatStorage {
    private final ChatStorage reads;
    private final UserStateStore state;
    private final PersistencePublisher publisher;
    private final Clock clock;
    private final Map<Long, String> notificationRecipients =
            new ConcurrentHashMap<Long, String>();

    /**
     * Creates the write-behind storage.
     *
     * @param reads read delegate
     * @param state local user projection
     * @param publisher persistence publisher
     * @param clock clock
     */
    public LocalWriteModelChatStorage(
            ChatStorage reads, UserStateStore state, PersistencePublisher publisher, Clock clock) {
        this.reads = Objects.requireNonNull(reads, "reads");
        this.state = Objects.requireNonNull(state, "state");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public void initialize() {
    }

    @Override
    public void connect(String name, Instant at) {
        LocalUser previous = state.find(name).orElse(null);
        if (previous == null) {
            previous = reads.findUser(name).map(LocalWriteModelChatStorage::toLocal).orElse(null);
        }
        boolean notifications = previous == null || previous.notificationsEnabled();
        putUser(name, true, notifications, at);
    }

    @Override
    public void disconnect(String name, Instant at) {
        LocalUser previous = state.find(name).orElse(null);
        boolean notifications = previous == null || previous.notificationsEnabled();
        putUser(name, false, notifications, at);
    }

    @Override
    public void setNotificationsEnabled(String name, boolean enabled) {
        LocalUser previous = state.find(name).orElse(null);
        if (previous == null) {
            ChatUser stored =
                    reads.findUser(name)
                            .orElseThrow(() -> new ChatNotFoundException("Unknown user: " + name));
            previous = toLocal(stored);
        }
        putUser(name, previous.online(), enabled, previous.lastSeen());
    }

    @Override
    public Optional<ChatUser> findUser(String name) {
        Optional<LocalUser> local = state.find(name);
        if (local.isPresent()) {
            return Optional.of(toChatUser(local.get()));
        }
        Optional<ChatUser> stored = reads.findUser(name);
        stored.ifPresent(user -> state.put(toLocal(user)));
        return stored;
    }

    @Override
    public List<ChatUser> allUsers() {
        if (state.all().isEmpty()) {
            for (ChatUser user : reads.allUsers()) {
                state.put(toLocal(user));
            }
        }
        ArrayList<ChatUser> users = new ArrayList<ChatUser>();
        for (LocalUser user : state.all()) {
            users.add(toChatUser(user));
        }
        return List.copyOf(users);
    }

    @Override
    public Message appendMessage(
            String sender, String text, List<String> notificationRecipients, Instant at) {
        Objects.requireNonNull(notificationRecipients, "notificationRecipients");
        Message message =
                new Message(MessageIds.nextMessageId(), sender, text, at);
        publisher.message(
                sender,
                MessagePersist.newBuilder().setMessage(ChatProtoMapper.toProto(message)).build());
        LinkedHashSet<String> unique = new LinkedHashSet<String>();
        for (String recipient : notificationRecipients) {
            unique.add(recipient);
        }
        for (String recipient : unique) {
            publishNotification(recipient, message, at);
        }
        return message;
    }

    @Override
    public List<Message> history(int limit) {
        return reads.history(limit);
    }

    @Override
    public Notification enqueueNotification(String recipient, Message message, Instant at) {
        return publishNotification(recipient, message, at);
    }

    @Override
    public List<Notification> pendingNotifications(String recipient) {
        List<Notification> pending = reads.pendingNotifications(recipient);
        for (Notification notification : pending) {
            notificationRecipients.put(notification.id(), recipient);
        }
        return pending;
    }

    @Override
    public void markNotificationDelivered(long notificationId, Instant at) {
        String recipient = notificationRecipients.remove(notificationId);
        String key = recipient == null ? Long.toString(notificationId) : recipient;
        publisher.ack(
                key,
                AckPersist.newBuilder().addNotificationIds(notificationId).build());
    }

    @Override
    public void markNotificationDelivered(String recipient, long notificationId, Instant at) {
        notificationRecipients.remove(notificationId);
        publisher.ack(
                recipient,
                AckPersist.newBuilder()
                        .setRecipient(recipient)
                        .addNotificationIds(notificationId)
                        .build());
    }

    @Override
    public void resetOnlineUsers() {
    }

    private Notification publishNotification(String recipient, Message message, Instant at) {
        long notificationId = MessageIds.notificationId(message.id(), recipient);
        Notification notification = new Notification(notificationId, recipient, message, at);
        publisher.notification(
                recipient,
                NotificationPersist.newBuilder()
                        .setRecipient(recipient)
                        .setNotificationId(notificationId)
                        .setMessage(ChatProtoMapper.toProto(message))
                        .build());
        return notification;
    }

    private void putUser(String name, boolean online, boolean notifications, Instant at) {
        LocalUser user = new LocalUser(name, online, notifications, at);
        state.put(user);
        publisher.user(
                name,
                UserStateEvent.newBuilder()
                        .setUser(name)
                        .setOnline(online)
                        .setNotificationsEnabled(notifications)
                        .setLastSeenEpochMillis(at.toEpochMilli())
                        .build());
    }

    private static LocalUser toLocal(ChatUser user) {
        return new LocalUser(
                user.name(), user.online(), user.notificationsEnabled(), user.lastSeen());
    }

    private static ChatUser toChatUser(LocalUser user) {
        return new ChatUser(
                user.name(), user.online(), user.notificationsEnabled(), user.lastSeen());
    }

    /**
     * Returns the clock used for generated timestamps.
     *
     * @return clock
     */
    public Clock clock() {
        return clock;
    }
}
