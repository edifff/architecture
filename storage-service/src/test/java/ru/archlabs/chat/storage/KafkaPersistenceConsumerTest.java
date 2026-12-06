package ru.archlabs.chat.storage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.Notification;
import ru.archlabs.proto.common.ChatMessage;
import ru.archlabs.proto.messaging.AckPersist;
import ru.archlabs.proto.messaging.MessagePersist;
import ru.archlabs.proto.messaging.NotificationPersist;
import ru.archlabs.proto.messaging.UserStateEvent;

final class KafkaPersistenceConsumerTest {
    @Test
    void appliesUserMessageNotificationAndAckRecords() {
        RecordingSink sink = new RecordingSink();
        KafkaPersistenceConsumer consumer = new KafkaPersistenceConsumer(sink);

        consumer.apply(record("chat.users", UserStateEvent.newBuilder()
                .setUser("alice")
                .setOnline(true)
                .setNotificationsEnabled(true)
                .setLastSeenEpochMillis(1000)
                .build().toByteArray()));
        consumer.apply(record("chat.persist.messages", MessagePersist.newBuilder()
                .setMessage(ChatMessage.newBuilder()
                        .setId(7)
                        .setSender("alice")
                        .setText("hello")
                        .setCreatedAtEpochMillis(1001))
                .build().toByteArray()));
        consumer.apply(record("chat.persist.notifications", NotificationPersist.newBuilder()
                .setRecipient("bob")
                .setNotificationId(9)
                .setMessage(ChatMessage.newBuilder()
                        .setId(7)
                        .setSender("alice")
                        .setText("hello")
                        .setCreatedAtEpochMillis(1001))
                .build().toByteArray()));
        consumer.apply(record("chat.acks", AckPersist.newBuilder()
                .setRecipient("bob")
                .addNotificationIds(9)
                .build().toByteArray()));

        Assertions.assertEquals(new ChatUser("alice", true, true, Instant.ofEpochMilli(1000)),
                sink.users.getFirst());
        Assertions.assertEquals(new Message(7, "alice", "hello", Instant.ofEpochMilli(1001)),
                sink.messages.getFirst());
        Assertions.assertEquals(9, sink.notifications.getFirst().id());
        Assertions.assertEquals(List.of(9L), sink.acknowledged);
    }

    private static ConsumerRecord<String, byte[]> record(String topic, byte[] value) {
        return new ConsumerRecord<String, byte[]>(
                topic, 0, 0L, 0L, TimestampType.CREATE_TIME, 0, 0, null, value,
                new RecordHeaders(), java.util.Optional.empty());
    }

    private static final class RecordingSink implements PersistenceSink {
        private final List<ChatUser> users = new ArrayList<ChatUser>();
        private final List<Message> messages = new ArrayList<Message>();
        private final List<Notification> notifications = new ArrayList<Notification>();
        private final List<Long> acknowledged = new ArrayList<Long>();

        @Override
        public void mergeUser(ChatUser user) {
            users.add(user);
        }

        @Override
        public void insertMessageIfAbsent(Message message) {
            messages.add(message);
        }

        @Override
        public void insertNotificationIfAbsent(Notification notification) {
            notifications.add(notification);
        }

        @Override
        public void markNotificationDelivered(long notificationId, Instant at) {
            acknowledged.add(notificationId);
        }

        @Override
        public void resetOnlineUsers() {
        }
    }
}
