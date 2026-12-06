package ru.archlabs.chat.api;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import ru.archlabs.chat.domain.ChatConflictException;
import ru.archlabs.chat.domain.ChatInternalException;
import ru.archlabs.chat.domain.ChatNotFoundException;
import ru.archlabs.chat.domain.ChatUnavailableException;
import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.ChatValidationException;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.proto.common.ChatMessage;
import ru.archlabs.proto.common.ChatNotification;
import ru.archlabs.proto.common.UserState;
import ru.archlabs.proto.messaging.ChatCommand;
import ru.archlabs.proto.messaging.ChatReply;
import ru.archlabs.proto.messaging.Operation;

/**
 * Chat gateway over Kafka request/reply and the API-owned event stream.
 */
public final class KafkaChatGateway implements ChatGateway {
    private static final String INVALID_ARGUMENT = "INVALID_ARGUMENT";
    private static final String NOT_FOUND = "NOT_FOUND";
    private static final String ALREADY_EXISTS = "ALREADY_EXISTS";
    private static final String UNAVAILABLE = "UNAVAILABLE";

    private final CommandBus bus;
    private final EventStream events;
    private final int partitions;
    private final Duration timeout;
    private final ChatMetrics metrics;
    private final java.util.concurrent.atomic.AtomicInteger inflight =
            new java.util.concurrent.atomic.AtomicInteger();

    /**
     * Creates a Kafka gateway with real Kafka clients.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param partitions partition count
     * @param timeout reply timeout
     */
    public KafkaChatGateway(String bootstrap, int partitions, Duration timeout) {
        this(new ChatMetrics(), bootstrap, partitions, timeout);
    }

    private KafkaChatGateway(
            ChatMetrics metrics, String bootstrap, int partitions, Duration timeout) {
        this(
                metrics,
                new KafkaCommandBus(bootstrap, partitions),
                new KafkaEventStream(bootstrap, metrics),
                partitions,
                timeout);
    }

    KafkaChatGateway(
            CommandBus bus, EventStream events, int partitions, Duration timeout) {
        this(new ChatMetrics(), bus, events, partitions, timeout);
    }

    private KafkaChatGateway(
            ChatMetrics metrics,
            CommandBus bus,
            EventStream events,
            int partitions,
            Duration timeout) {
        this.metrics = metrics;
        this.bus = bus;
        this.events = events;
        this.partitions = partitions;
        this.timeout = timeout;
    }

    @Override
    public ChatUser connect(String user) {
        metrics.requestProcessed("api_connect");
        return map(await(command(Operation.CONNECT, user, "", 0, false, List.of())).getUser());
    }

    @Override
    public void disconnect(String user) {
        metrics.requestProcessed("api_disconnect");
        await(command(Operation.DISCONNECT, user, "", 0, false, List.of()));
    }

    @Override
    public Message send(String user, String text) {
        metrics.requestProcessed("api_send");
        return map(await(command(Operation.SEND, user, text, 0, false, List.of())).getMessage());
    }

    @Override
    public List<Message> history(String user, int limit) {
        metrics.requestProcessed("api_history");
        ChatReply reply =
                await(command(Operation.HISTORY, user, "", limit, false, List.of()));
        ArrayList<Message> messages = new ArrayList<Message>();
        for (ChatMessage message : reply.getMessagesList()) {
            messages.add(map(message));
        }
        return messages;
    }

    @Override
    public void setNotificationsEnabled(String user, boolean enabled) {
        metrics.requestProcessed("api_set_notifications");
        await(command(Operation.SET_NOTIFICATIONS, user, "", 0, enabled, List.of()));
    }

    @Override
    public ChatUser user(String user) {
        metrics.requestProcessed("api_get_user");
        return map(await(command(Operation.GET_USER, user, "", 0, false, List.of())).getUser());
    }

    @Override
    public AutoCloseable subscribe(String user, Consumer<Message> listener) {
        metrics.requestProcessed("api_subscribe");
        ChatUser state = user(user);
        AutoCloseable subscription = events.subscribe(user, listener);
        try {
            if (!state.notificationsEnabled()) {
                return subscription;
            }
            ChatReply pending = await(command(Operation.PENDING, user, "", 0, false, List.of()));
            ArrayList<Long> ids = new ArrayList<Long>();
            for (ChatNotification notification : pending.getNotificationsList()) {
                listener.accept(map(notification.getMessage()));
                ids.add(notification.getId());
            }
            if (!ids.isEmpty()) {
                await(command(Operation.ACK, user, "", 0, false, ids));
            }
            return subscription;
        } catch (RuntimeException exception) {
            closeQuietly(subscription);
            throw exception;
        }
    }

    @Override
    public StatusReport broadcastStatus(String user, String text) {
        metrics.requestProcessed("api_status");
        ChatReply reply = await(command(Operation.STATUS, user, text, 0, false, List.of()));
        Message message = map(reply.getMessage());
        ShardReport report =
                new ShardReport(
                        reply.getReport().getShard(),
                        reply.getReport().getChats(),
                        reply.getReport().getDelivered(),
                        reply.getReport().getQueued());
        return new StatusReport(
                user,
                message,
                1,
                report.chats(),
                report.delivered(),
                report.queued(),
                List.of(report));
    }

    @Override
    public ShardAssignment shardAssignment(String user) {
        int partition = ru.archlabs.chat.messaging.Partitions.shardOf(user, partitions);
        return new ShardAssignment(user, Integer.toString(partition), partitions);
    }

    @Override
    public ChatMetrics metrics() {
        return metrics;
    }

    @Override
    public void close() {
        try {
            events.close();
        } finally {
            bus.close();
        }
    }

    private ChatReply await(ChatCommand command) {
        String operation = command.getOperation().name();
        long start = System.nanoTime();
        metrics.kafkaInflight(inflight.incrementAndGet());
        boolean ok = false;
        try {
            try {
                ChatReply reply = getReply(bus.submit(command), command);
                ok = true;
                return reply;
            } catch (TimeoutException first) {
                bus.cancel(command.getRequestId());
                ChatReply reply = getReply(bus.submit(command), command);
                ok = true;
                return reply;
            }
        } catch (TimeoutException second) {
            bus.cancel(command.getRequestId());
            throw new ChatUnavailableException("Chat command timed out: " + command.getOperation());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new ChatInternalException("Interrupted while waiting for chat reply", exception);
        } catch (ExecutionException exception) {
            Throwable cause = exception.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new ChatInternalException("Chat command failed", cause);
        } finally {
            metrics.kafkaCommand(operation, ok ? "ok" : "error");
            metrics.kafkaLatency(operation, (System.nanoTime() - start) / 1_000_000_000.0);
            metrics.kafkaInflight(inflight.decrementAndGet());
        }
    }

    private ChatReply getReply(
            CompletableFuture<ChatReply> future, ChatCommand command)
            throws InterruptedException, ExecutionException, TimeoutException {
        ChatReply reply = future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!reply.getOk()) {
            throw mapError(reply);
        }
        return reply;
    }

    private static ChatCommand command(
            Operation operation,
            String user,
            String text,
            int limit,
            boolean enabled,
            List<Long> ids) {
        return ChatCommand.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(operation)
                .setUser(user)
                .setText(text)
                .setLimit(limit)
                .setEnabled(enabled)
                .addAllNotificationIds(ids)
                .build();
    }

    private static RuntimeException mapError(ChatReply reply) {
        String message =
                reply.getErrorMessage().isBlank() ? reply.getErrorCode() : reply.getErrorMessage();
        return switch (reply.getErrorCode()) {
            case INVALID_ARGUMENT -> new ChatValidationException(message);
            case NOT_FOUND -> new ChatNotFoundException(message);
            case ALREADY_EXISTS -> new ChatConflictException(message);
            case UNAVAILABLE -> new ChatUnavailableException(message);
            default -> new ChatInternalException(message, null);
        };
    }

    private static ChatUser map(UserState user) {
        return new ChatUser(
                user.getName(),
                user.getOnline(),
                user.getNotificationsEnabled(),
                Instant.ofEpochMilli(user.getLastSeenEpochMillis()));
    }

    private static Message map(ChatMessage message) {
        return new Message(
                message.getId(),
                message.getSender(),
                message.getText(),
                Instant.ofEpochMilli(message.getCreatedAtEpochMillis()));
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception ignored) {
        }
    }
}
