package ru.archlabs.chat.chat;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.storage.InMemoryChatStorage;
import ru.archlabs.proto.messaging.AckPersist;
import ru.archlabs.proto.messaging.MessagePersist;
import ru.archlabs.proto.messaging.NotificationPersist;
import ru.archlabs.proto.messaging.UserStateEvent;

final class LocalWriteModelChatStorageTest {
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void connectUpdatesLocalStateAndPublishesUserEvent() {
        RecordingPublisher publisher = new RecordingPublisher();
        UserStateStore state = new UserStateStore();
        LocalWriteModelChatStorage storage = storage(state, publisher);

        storage.connect("alice", NOW);

        Assertions.assertTrue(state.find("alice").orElseThrow().online());
        Assertions.assertEquals(1, publisher.users.size());
        Assertions.assertEquals("alice", publisher.users.getFirst().getUser());
    }

    @Test
    void connectOnColdStatePreservesStoredNotificationPreference() {
        RecordingPublisher publisher = new RecordingPublisher();
        InMemoryChatStorage reads = new InMemoryChatStorage();
        reads.connect("alice", NOW);
        reads.setNotificationsEnabled("alice", false);
        LocalWriteModelChatStorage storage =
                new LocalWriteModelChatStorage(
                        reads,
                        new UserStateStore(),
                        publisher,
                        Clock.fixed(NOW, ZoneOffset.UTC));

        storage.connect("alice", NOW);

        Assertions.assertFalse(publisher.users.getFirst().getNotificationsEnabled());
    }

    @Test
    void appendMessagePublishesMessageAndOfflineNotification() {
        RecordingPublisher publisher = new RecordingPublisher();
        UserStateStore state = new UserStateStore();
        state.put(new LocalUser("alice", false, true, NOW));
        LocalWriteModelChatStorage storage = storage(state, publisher);

        Message message = storage.appendMessage("bob", "hello", List.of("alice"), NOW);

        Assertions.assertEquals(1, publisher.messages.size());
        Assertions.assertEquals(message.id(), publisher.messages.getFirst().getMessage().getId());
        Assertions.assertEquals(1, publisher.notifications.size());
        Assertions.assertEquals("alice", publisher.notifications.getFirst().getRecipient());
    }

    @Test
    void acknowledgementPublishesAckEvent() {
        RecordingPublisher publisher = new RecordingPublisher();
        LocalWriteModelChatStorage storage = storage(new UserStateStore(), publisher);

        storage.markNotificationDelivered(9L, NOW);

        Assertions.assertEquals(List.of(9L), publisher.acknowledged);
    }

    @Test
    void acknowledgementUsesRecipientAsPartitionKey() {
        RecordingPublisher publisher = new RecordingPublisher();
        LocalWriteModelChatStorage storage = storage(new UserStateStore(), publisher);

        storage.markNotificationDelivered("alice", 9L, NOW);

        Assertions.assertEquals("alice", publisher.ackKeys.getFirst());
        Assertions.assertEquals("alice", publisher.ackRecipients.getFirst());
    }

    private static LocalWriteModelChatStorage storage(
            UserStateStore state, RecordingPublisher publisher) {
        return new LocalWriteModelChatStorage(
                new InMemoryChatStorage(),
                state,
                publisher,
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static final class RecordingPublisher implements PersistencePublisher {
        private final List<UserStateEvent> users = new ArrayList<UserStateEvent>();
        private final List<MessagePersist> messages = new ArrayList<MessagePersist>();
        private final List<NotificationPersist> notifications =
                new ArrayList<NotificationPersist>();
        private final List<Long> acknowledged = new ArrayList<Long>();
        private final List<String> ackKeys = new ArrayList<String>();
        private final List<String> ackRecipients = new ArrayList<String>();

        @Override
        public void user(String key, UserStateEvent event) {
            users.add(event);
        }

        @Override
        public void message(String key, MessagePersist event) {
            messages.add(event);
        }

        @Override
        public void notification(String key, NotificationPersist event) {
            notifications.add(event);
        }

        @Override
        public void ack(String key, AckPersist event) {
            ackKeys.add(key);
            ackRecipients.add(event.getRecipient());
            acknowledged.addAll(event.getNotificationIdsList());
        }
    }
}
