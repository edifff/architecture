package ru.archlabs.chat.chat;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.chat.service.ChatServerImpl;
import ru.archlabs.chat.storage.InMemoryChatStorage;
import ru.archlabs.proto.messaging.ChatCommand;
import ru.archlabs.proto.messaging.ChatEvent;
import ru.archlabs.proto.messaging.ChatReply;
import ru.archlabs.proto.messaging.Operation;

final class ChatCommandHandlerTest {
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void connectAndSendResumeSessionAndPublishEvent() {
        RecordingEvents events = new RecordingEvents();
        ChatCommandHandler handler = handler(events);

        ChatReply connected = handler.handle(command("req-1", Operation.CONNECT, "alice", ""));
        Assertions.assertTrue(connected.getOk());
        Assertions.assertTrue(connected.getUser().getOnline());

        ChatReply sent = handler.handle(command("req-2", Operation.SEND, "alice", "hello"));
        Assertions.assertTrue(sent.getOk());
        Assertions.assertEquals("hello", sent.getMessage().getText());
        Assertions.assertEquals(1, events.events.size());
    }

    @Test
    void historyForUnknownUserDoesNotCreateTheUser() {
        ChatCommandHandler handler = handler(new RecordingEvents());

        ChatReply reply = handler.handle(command("req-h", Operation.HISTORY, "nobody", ""));

        Assertions.assertFalse(reply.getOk());
        Assertions.assertEquals("NOT_FOUND", reply.getErrorCode());
    }

    @Test
    void settingsForUnknownUserDoesNotCreateTheUser() {
        ChatCommandHandler handler = handler(new RecordingEvents());

        ChatReply reply =
                handler.handle(command("req-s", Operation.SET_NOTIFICATIONS, "nobody", ""));

        Assertions.assertFalse(reply.getOk());
        Assertions.assertEquals("NOT_FOUND", reply.getErrorCode());
    }

    @Test
    void unknownUserFailsWithNotFound() {
        ChatCommandHandler handler = handler(new RecordingEvents());

        ChatReply reply = handler.handle(command("req-3", Operation.GET_USER, "nobody", ""));

        Assertions.assertFalse(reply.getOk());
        Assertions.assertEquals("NOT_FOUND", reply.getErrorCode());
    }

    private static ChatCommandHandler handler(RecordingEvents events) {
        RecordingPersistence persistence = new RecordingPersistence();
        UserStateStore state = new UserStateStore();
        LocalWriteModelChatStorage storage =
                new LocalWriteModelChatStorage(
                        new InMemoryChatStorage(),
                        state,
                        persistence,
                        Clock.fixed(NOW, ZoneOffset.UTC));
        ChatServerImpl server =
                new ChatServerImpl(
                        storage,
                        new ChatMetrics(),
                        Clock.fixed(NOW, ZoneOffset.UTC),
                        ChatServerImpl.DeliveryMode.EVENT_STREAM);
        return new ChatCommandHandler(server, storage, events);
    }

    private static ChatCommand command(
            String requestId, Operation operation, String user, String text) {
        return ChatCommand.newBuilder()
                .setRequestId(requestId)
                .setOperation(operation)
                .setUser(user)
                .setText(text)
                .build();
    }

    private static final class RecordingEvents implements EventPublisher {
        private final List<ChatEvent> events = new ArrayList<ChatEvent>();

        @Override
        public void publish(String key, ChatEvent event) {
            events.add(event);
        }
    }

    private static final class RecordingPersistence implements PersistencePublisher {
        @Override
        public void user(String key, ru.archlabs.proto.messaging.UserStateEvent event) {
        }

        @Override
        public void message(String key, ru.archlabs.proto.messaging.MessagePersist event) {
        }

        @Override
        public void notification(
                String key, ru.archlabs.proto.messaging.NotificationPersist event) {
        }

        @Override
        public void ack(String key, ru.archlabs.proto.messaging.AckPersist event) {
        }
    }
}
