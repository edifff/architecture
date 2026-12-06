package ru.archlabs.chat.api;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.domain.ChatNotFoundException;
import ru.archlabs.chat.domain.ChatValidationException;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.proto.common.ChatMessage;
import ru.archlabs.proto.messaging.ChatCommand;
import ru.archlabs.proto.messaging.ChatReply;
import ru.archlabs.proto.messaging.Operation;

final class KafkaChatGatewayTest {
    @Test
    void sendPublishesCommandAndMapsReply() {
        FakeCommandBus bus = new FakeCommandBus();
        bus.responder = command -> ChatReply.newBuilder()
                .setRequestId(command.getRequestId())
                .setOk(true)
                .setMessage(ChatMessage.newBuilder()
                        .setId(7)
                        .setSender("alice")
                        .setText("hello")
                        .setCreatedAtEpochMillis(1000))
                .build();
        KafkaChatGateway gateway =
                new KafkaChatGateway(bus, new FakeEventStream(), 3, Duration.ofSeconds(1));

        Message message = gateway.send("alice", "hello");

        Assertions.assertEquals(new Message(7, "alice", "hello", Instant.ofEpochMilli(1000)),
                message);
        Assertions.assertEquals(Operation.SEND, bus.commands.getFirst().getOperation());
    }

    @Test
    void replyErrorMapsToDomainException() {
        FakeCommandBus bus = new FakeCommandBus();
        bus.responder = command -> ChatReply.newBuilder()
                .setRequestId(command.getRequestId())
                .setOk(false)
                .setErrorCode("INVALID_ARGUMENT")
                .setErrorMessage("blank")
                .build();
        KafkaChatGateway gateway =
                new KafkaChatGateway(bus, new FakeEventStream(), 3, Duration.ofSeconds(1));

        Assertions.assertThrows(
                ChatValidationException.class, () -> gateway.send("alice", ""));
    }

    @Test
    void retriesOnceAfterReplyTimeout() {
        FlakyCommandBus bus = new FlakyCommandBus();
        KafkaChatGateway gateway =
                new KafkaChatGateway(bus, new FakeEventStream(), 3, Duration.ofMillis(200));

        Message message = gateway.send("alice", "hello");

        Assertions.assertEquals("hello", message.text());
        Assertions.assertEquals(2, bus.attempts);
    }

    @Test
    void subscribeDoesNotReplayPendingNotificationsWhenDisabled() {
        FakeCommandBus bus = new FakeCommandBus();
        bus.responder = command -> {
            if (command.getOperation() == Operation.GET_USER) {
                return ChatReply.newBuilder()
                        .setRequestId(command.getRequestId())
                        .setOk(true)
                        .setUser(ru.archlabs.proto.common.UserState.newBuilder()
                                .setName("alice")
                                .setOnline(true)
                                .setNotificationsEnabled(false)
                                .setLastSeenEpochMillis(1000))
                        .build();
            }
            throw new AssertionError("PENDING must not be requested: " + command.getOperation());
        };
        KafkaChatGateway gateway =
                new KafkaChatGateway(bus, new FakeEventStream(), 3, Duration.ofSeconds(1));

        AutoCloseable subscription = gateway.subscribe("alice", message -> {
        });
        Assertions.assertNotNull(subscription);
    }

    @Test
    void notFoundMapsToNotFound() {
        FakeCommandBus bus = new FakeCommandBus();
        bus.responder = command -> ChatReply.newBuilder()
                .setRequestId(command.getRequestId())
                .setOk(false)
                .setErrorCode("NOT_FOUND")
                .setErrorMessage("missing")
                .build();
        KafkaChatGateway gateway =
                new KafkaChatGateway(bus, new FakeEventStream(), 3, Duration.ofSeconds(1));

        Assertions.assertThrows(ChatNotFoundException.class, () -> gateway.user("alice"));
    }

    private static final class FakeCommandBus implements CommandBus {
        private final List<ChatCommand> commands = new ArrayList<ChatCommand>();
        private Function<ChatCommand, ChatReply> responder;

        @Override
        public CompletableFuture<ChatReply> submit(ChatCommand command) {
            commands.add(command);
            return CompletableFuture.completedFuture(responder.apply(command));
        }

        @Override
        public void cancel(String requestId) {
        }

        @Override
        public void close() {
        }
    }

    private static final class FlakyCommandBus implements CommandBus {
        private int attempts;

        @Override
        public CompletableFuture<ChatReply> submit(ChatCommand command) {
            attempts++;
            if (attempts == 1) {
                return new CompletableFuture<ChatReply>();
            }
            return CompletableFuture.completedFuture(
                    ChatReply.newBuilder()
                            .setRequestId(command.getRequestId())
                            .setOk(true)
                            .setMessage(ChatMessage.newBuilder()
                                    .setId(7L)
                                    .setSender("alice")
                                    .setText("hello")
                                    .setCreatedAtEpochMillis(1000))
                            .build());
        }

        @Override
        public void cancel(String requestId) {
        }

        @Override
        public void close() {
        }
    }

    private static final class FakeEventStream implements EventStream {
        @Override
        public AutoCloseable subscribe(String user, Consumer<Message> listener) {
            return () -> {
            };
        }

        @Override
        public void close() {
        }
    }
}
