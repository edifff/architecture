package ru.archlabs.chat.chat;

import java.time.Instant;
import java.util.List;

import ru.archlabs.chat.ChatSession;
import ru.archlabs.chat.DeliverySummary;
import ru.archlabs.chat.StatusDispatch;
import ru.archlabs.chat.domain.ChatConflictException;
import ru.archlabs.chat.domain.ChatException;
import ru.archlabs.chat.domain.ChatInternalException;
import ru.archlabs.chat.domain.ChatNotFoundException;
import ru.archlabs.chat.domain.ChatUnavailableException;
import ru.archlabs.chat.domain.ChatValidationException;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.MessageIds;
import ru.archlabs.chat.domain.Notification;
import ru.archlabs.chat.service.ChatServerImpl;
import ru.archlabs.chat.storage.ChatStorage;
import ru.archlabs.proto.chat.DeliveryReport;
import ru.archlabs.proto.messaging.ChatCommand;
import ru.archlabs.proto.messaging.ChatEvent;
import ru.archlabs.proto.messaging.ChatReply;

/**
 * Handles one client command on the partition owner.
 */
public final class ChatCommandHandler {
    private static final String INVALID_ARGUMENT = "INVALID_ARGUMENT";
    private static final String NOT_FOUND = "NOT_FOUND";
    private static final String ALREADY_EXISTS = "ALREADY_EXISTS";
    private static final String UNAVAILABLE = "UNAVAILABLE";
    private static final String INTERNAL = "INTERNAL";

    private final ChatServerImpl server;
    private final ChatStorage storage;
    private final EventPublisher events;

    /**
     * Creates a command handler.
     *
     * @param server chat server
     * @param storage write-behind storage
     * @param events event publisher
     */
    public ChatCommandHandler(
            ChatServerImpl server, ChatStorage storage, EventPublisher events) {
        this.server = server;
        this.storage = storage;
        this.events = events;
    }

    /**
     * Handles a command and produces a reply.
     *
     * @param command client command
     * @return reply
     */
    public ChatReply handle(ChatCommand command) {
        long start = System.nanoTime();
        ChatReply reply =
                MessageIds.withCommand(command.getRequestId(), () -> handleInternal(command));
        server.metrics()
                .kafkaCommand(command.getOperation().name(), reply.getOk() ? "ok" : "error");
        server.metrics()
                .kafkaLatency(
                        command.getOperation().name(),
                        (System.nanoTime() - start) / 1_000_000_000.0);
        return reply;
    }

    private ChatReply handleInternal(ChatCommand command) {
        try {
            return switch (command.getOperation()) {
                case CONNECT -> connect(command);
                case DISCONNECT -> disconnect(command);
                case SEND -> send(command);
                case STATUS -> status(command);
                case HISTORY -> history(command);
                case SET_NOTIFICATIONS -> setNotifications(command);
                case GET_USER -> user(command);
                case PENDING -> pending(command);
                case ACK -> acknowledge(command);
                default -> error(command, INTERNAL, "Unsupported operation");
            };
        } catch (ChatException exception) {
            return error(command, code(exception), exception.getMessage());
        } catch (RuntimeException exception) {
            return error(command, INTERNAL, exception.getMessage());
        }
    }

    private ChatReply connect(ChatCommand command) {
        ChatSession session = server.findSession(command.getUser());
        if (session == null) {
            session = server.connect(command.getUser());
        }
        return base(command).setUser(ChatProtoMapper.toProto(server.user(session.userName()))).build();
    }

    private ChatReply disconnect(ChatCommand command) {
        server.disconnect(command.getUser());
        return base(command).build();
    }

    private ChatReply send(ChatCommand command) {
        ChatSession session = ensureSession(command.getUser());
        Message message = session.send(command.getText());
        events.publish(
                command.getUser(),
                ChatEvent.newBuilder()
                        .setMessage(ChatProtoMapper.toProto(message))
                        .setBroadcast(true)
                        .build());
        return base(command).setMessage(ChatProtoMapper.toProto(message)).build();
    }

    private ChatReply status(ChatCommand command) {
        ChatSession session = ensureSession(command.getUser());
        StatusDispatch dispatch = session.broadcastStatus(command.getText());
        events.publish(
                command.getUser(),
                ChatEvent.newBuilder()
                        .setMessage(ChatProtoMapper.toProto(dispatch.message()))
                        .setBroadcast(true)
                        .build());
        DeliverySummary summary = dispatch.summary();
        return base(command)
                .setMessage(ChatProtoMapper.toProto(dispatch.message()))
                .setReport(
                        DeliveryReport.newBuilder()
                                .setShard("kafka")
                                .setChats(summary.chats())
                                .setDelivered(summary.delivered())
                                .setQueued(summary.queued())
                                .build())
                .build();
    }

    private ChatReply history(ChatCommand command) {
        requireOnline(command.getUser());
        List<Message> messages = server.history(command.getLimit());
        ChatReply.Builder builder = base(command);
        for (Message message : messages) {
            builder.addMessages(ChatProtoMapper.toProto(message));
        }
        return builder.build();
    }

    private ChatReply setNotifications(ChatCommand command) {
        requireOnline(command.getUser());
        storage.setNotificationsEnabled(command.getUser(), command.getEnabled());
        return base(command).build();
    }

    private void requireOnline(String user) {
        if (!server.user(user).online()) {
            throw new ChatConflictException("User is not connected: " + user);
        }
    }

    private ChatReply user(ChatCommand command) {
        return base(command)
                .setUser(ChatProtoMapper.toProto(server.user(command.getUser())))
                .build();
    }

    private ChatReply pending(ChatCommand command) {
        List<Notification> pending = storage.pendingNotifications(command.getUser());
        ChatReply.Builder builder = base(command);
        for (Notification notification : pending) {
            builder.addNotifications(ChatProtoMapper.toProto(notification));
        }
        return builder.build();
    }

    private ChatReply acknowledge(ChatCommand command) {
        Instant at = Instant.now();
        for (long notificationId : command.getNotificationIdsList()) {
            storage.markNotificationDelivered(command.getUser(), notificationId, at);
        }
        return base(command).build();
    }

    private ChatSession ensureSession(String user) {
        ChatSession session = server.findSession(user);
        if (session == null) {
            session = server.connect(user);
            server.metrics().sessionResumed();
        }
        return session;
    }

    /**
     * Returns the shared metrics registry.
     *
     * @return metrics
     */
    public ru.archlabs.chat.metrics.ChatMetrics metrics() {
        return server.metrics();
    }

    private static ChatReply.Builder base(ChatCommand command) {
        return ChatReply.newBuilder().setRequestId(command.getRequestId()).setOk(true);
    }

    private static ChatReply error(ChatCommand command, String code, String message) {
        return ChatReply.newBuilder()
                .setRequestId(command.getRequestId())
                .setOk(false)
                .setErrorCode(code)
                .setErrorMessage(message == null ? code : message)
                .build();
    }

    private static String code(ChatException exception) {
        if (exception instanceof ChatValidationException) {
            return INVALID_ARGUMENT;
        }
        if (exception instanceof ChatNotFoundException) {
            return NOT_FOUND;
        }
        if (exception instanceof ChatConflictException) {
            return ALREADY_EXISTS;
        }
        if (exception instanceof ChatUnavailableException) {
            return UNAVAILABLE;
        }
        if (exception instanceof ChatInternalException) {
            return INTERNAL;
        }
        return INTERNAL;
    }
}
