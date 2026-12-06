package ru.archlabs.chat.service;

import java.time.Clock;
import java.util.List;
import java.util.Objects;

import ru.archlabs.chat.ChatServer;
import ru.archlabs.chat.ChatSession;
import ru.archlabs.chat.DeliverySummary;
import ru.archlabs.chat.StatusDispatch;
import ru.archlabs.chat.domain.ChatConflictException;
import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.ChatValidationException;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.chat.storage.ChatStorage;
import ru.archlabs.chat.storage.InMemoryChatStorage;

/**
 * Coordinates the logical categories while keeping one lock around session state.
 */
public final class ChatServerImpl implements ChatServer {
    private static final String HISTORY_OPERATION = "history";

    /**
     * How live messages reach clients.
     */
    public enum DeliveryMode {
        /** Deliver directly to local session listeners. */
        LOCAL,
        /** Publish events; the API owns SSE connections. */
        EVENT_STREAM
    }

    private final Object lock = new Object();
    private final SessionRegistry sessions = new SessionRegistry();
    private final ChatMetrics metrics;
    private final UserAccountService users;
    private final MessageService messages;
    private final NotificationService notifications;
    private final MessageDeliveryService delivery;
    private final DeliveryMode deliveryMode;

    public ChatServerImpl() {
        this(new InMemoryChatStorage());
    }

    public ChatServerImpl(ChatStorage storage) {
        this(storage, new ChatMetrics());
    }

    public ChatServerImpl(ChatStorage storage, ChatMetrics metrics) {
        this(storage, metrics, Clock.systemUTC());
    }

    public ChatServerImpl(ChatStorage storage, ChatMetrics metrics, Clock clock) {
        this(storage, metrics, clock, DeliveryMode.LOCAL);
    }

    /**
     * Creates a server with an explicit delivery mode.
     *
     * @param storage storage port
     * @param metrics metrics registry
     * @param clock clock
     * @param deliveryMode delivery mode
     */
    public ChatServerImpl(
            ChatStorage storage, ChatMetrics metrics, Clock clock, DeliveryMode deliveryMode) {
        Objects.requireNonNull(storage, "storage");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.deliveryMode = Objects.requireNonNull(deliveryMode, "deliveryMode");
        this.users = new UserAccountService(storage, clock);
        this.messages = new MessageService(storage, clock);
        this.notifications = new NotificationService(storage, clock);
        this.delivery = new MessageDeliveryService(users, notifications, metrics);
    }

    @Override
    public ChatSession connect(String userName) {
        String user = requireName(userName);
        metrics.requestProcessed("connect");
        synchronized (lock) {
            if (sessions.contains(user)) {
                throw new ChatConflictException("User is already connected: " + user);
            }
            ChatUser state = users.connect(user);
            ChatSessionImpl session = new ChatSessionImpl(this, user);
            sessions.add(session);
            metrics.onlineUsers(sessions.size());
            if (deliveryMode == DeliveryMode.LOCAL && state.notificationsEnabled()) {
                notifications
                        .pending(user)
                        .forEach(pending -> session.deliver(pending.message(), pending.id()));
            }
            return session;
        }
    }

    @Override
    public ChatUser user(String userName) {
        metrics.requestProcessed("user");
        synchronized (lock) {
            return users.require(userName);
        }
    }

    @Override
    public List<Message> history(int limit) {
        metrics.requestProcessed(HISTORY_OPERATION);
        return messages.history(limit);
    }

    /**
     * Finds the live session for a user.
     *
     * @param userName user name
     * @return live session or {@code null}
     */
    public ChatSession findSession(String userName) {
        synchronized (lock) {
            return sessions.find(userName).orElse(null);
        }
    }

    /**
     * Disconnects a user even when this worker does not hold the live session.
     *
     * @param userName user name
     */
    public void disconnect(String userName) {
        String user = requireName(userName);
        synchronized (lock) {
            ChatSessionImpl session = sessions.find(user).orElse(null);
            if (session == null) {
                users.disconnect(user);
                metrics.onlineUsers(sessions.size());
            } else {
                session.close();
            }
        }
    }

    @Override
    public ChatMetrics metrics() {
        return metrics;
    }

    Message send(ChatSessionImpl session, String text) {
        return dispatch(session, text, "send").message();
    }

    StatusDispatch sendStatus(ChatSessionImpl session, String text) {
        return dispatch(session, text, "status");
    }

    @Override
    public DeliverySummary deliver(Message message) {
        Objects.requireNonNull(message, "message");
        metrics.requestProcessed("deliver");
        List<ChatSessionImpl> liveSessions;
        List<String> offlineRecipients;
        int chats;
        synchronized (lock) {
            List<ChatUser> localUsers = users.users();
            chats = localUsers.size();
            offlineRecipients = offlineRecipients(localUsers);
            for (String recipient : offlineRecipients) {
                notifications.enqueue(recipient, message);
            }
            metrics.notificationStored(offlineRecipients.size());
            liveSessions = sessions.snapshot();
        }
        int delivered =
                deliveryMode == DeliveryMode.LOCAL
                        ? delivery.deliver(liveSessions, message)
                        : 0;
        return new DeliverySummary(chats, delivered, offlineRecipients.size());
    }

    private StatusDispatch dispatch(ChatSessionImpl session, String text, String operation) {
        metrics.requestProcessed(operation);
        Message message;
        List<ChatSessionImpl> liveSessions;
        List<String> offlineRecipients;
        int chats;
        synchronized (lock) {
            requireActive(session);
            List<ChatUser> localUsers = users.users();
            chats = localUsers.size();
            offlineRecipients = offlineRecipients(localUsers);
            message = messages.append(session.userName(), text, offlineRecipients);
            metrics.notificationStored(offlineRecipients.size());
            liveSessions = sessions.snapshot();
        }
        int delivered =
                deliveryMode == DeliveryMode.LOCAL
                        ? delivery.deliver(liveSessions, message)
                        : 0;
        return new StatusDispatch(
                message, new DeliverySummary(chats, delivered, offlineRecipients.size()));
    }

    private List<String> offlineRecipients(List<ChatUser> localUsers) {
        if (deliveryMode == DeliveryMode.EVENT_STREAM) {
            return localUsers.stream()
                    .filter(user -> !user.online() && user.notificationsEnabled())
                    .map(ChatUser::name)
                    .toList();
        }
        return localUsers.stream()
                .filter(user -> !sessions.contains(user.name()))
                .map(ChatUser::name)
                .toList();
    }

    List<Message> history(ChatSessionImpl session, int limit) {
        metrics.requestProcessed(HISTORY_OPERATION);
        synchronized (lock) {
            requireActive(session);
            return messages.history(limit);
        }
    }

    void setNotificationsEnabled(ChatSessionImpl session, boolean enabled) {
        metrics.requestProcessed("set_notifications");
        synchronized (lock) {
            requireActive(session);
            users.setNotificationsEnabled(session.userName(), enabled);
            if (enabled) {
                notifications
                        .pending(session.userName())
                        .forEach(
                                pending ->
                                        session.deliver(pending.message(), pending.id()));
            } else {
                session.clearPendingNotifications();
            }
        }
    }

    void disconnect(ChatSessionImpl session) {
        metrics.requestProcessed("disconnect");
        synchronized (lock) {
            if (sessions.remove(session)) {
                users.disconnect(session.userName());
                metrics.onlineUsers(sessions.size());
            }
        }
    }

    void notificationDelivered(ChatSessionImpl session, long notificationId) {
        notifications.acknowledge(notificationId);
        metrics.notificationDelivered("backlog", 1);
    }

    @Override
    public void close() {
        synchronized (lock) {
            for (ChatSessionImpl session : sessions.snapshot()) {
                session.close();
            }
            sessions.clear();
            metrics.onlineUsers(0);
            users.close();
        }
    }

    private void requireActive(ChatSessionImpl session) {
        if (sessions.find(session.userName()).orElse(null) != session) {
            throw new ChatConflictException("Session is not active");
        }
    }

    private static String requireName(String value) {
        if (value == null || value.isBlank()) {
            throw new ChatValidationException("Username must not be blank");
        }
        return value.strip();
    }
}
