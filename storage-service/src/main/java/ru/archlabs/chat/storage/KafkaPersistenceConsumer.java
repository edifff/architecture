package ru.archlabs.chat.storage;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;

import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.Notification;
import ru.archlabs.chat.messaging.KafkaClients;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.proto.common.ChatMessage;
import ru.archlabs.proto.messaging.AckPersist;
import ru.archlabs.proto.messaging.MessagePersist;
import ru.archlabs.proto.messaging.NotificationPersist;
import ru.archlabs.proto.messaging.UserStateEvent;

/**
 * Applies partition-N persistence records to the local PostgreSQL shard.
 */
public final class KafkaPersistenceConsumer {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);
    private static final String SINK = "sink";

    private final PersistenceSink sink;
    private final ChatMetrics metrics;
    private final Consumer<String, byte[]> consumer;
    private final AtomicBoolean running = new AtomicBoolean();
    private final int shardIndex;
    private Thread thread;

    /**
     * Creates a handler-only consumer for tests.
     *
     * @param sink persistence sink
     */
    KafkaPersistenceConsumer(PersistenceSink sink) {
        this.sink = Objects.requireNonNull(sink, SINK);
        this.metrics = new ChatMetrics();
        this.consumer = null;
        this.shardIndex = 0;
    }

    /**
     * Creates a consumer assigned to one partition of every persistence topic.
     *
     * @param sink persistence sink
     * @param bootstrap Kafka bootstrap servers
     * @param shardIndex partition and storage shard index
     * @param metrics metrics registry
     */
    public KafkaPersistenceConsumer(
            PersistenceSink sink, String bootstrap, int shardIndex, ChatMetrics metrics) {
        this.sink = Objects.requireNonNull(sink, SINK);
        this.metrics = metrics;
        this.shardIndex = shardIndex;
        this.consumer = KafkaClients.consumer(bootstrap, "storage-" + shardIndex);
        this.consumer.assign(
                List.of(
                        new TopicPartition(KafkaTopics.USERS, shardIndex),
                        new TopicPartition(KafkaTopics.PERSIST_MESSAGES, shardIndex),
                        new TopicPartition(KafkaTopics.PERSIST_NOTIFICATIONS, shardIndex),
                        new TopicPartition(KafkaTopics.ACKS, shardIndex)));
    }

    /**
     * Starts the polling thread.
     */
    public void start() {
        if (consumer == null) {
            throw new IllegalStateException("A Kafka consumer is required to start");
        }
        sink.resetOnlineUsers();
        seekUsersToBeginning();
        running.set(true);
        thread = new Thread(this::pollLoop, "storage-kafka-persistence");
        thread.start();
    }

    private void seekUsersToBeginning() {
        consumer.seekToBeginning(List.of(new TopicPartition(KafkaTopics.USERS, shardIndex)));
    }

    private void pollLoop() {
        try {
            while (running.get()) {
                ConsumerRecords<String, byte[]> records = consumer.poll(POLL_TIMEOUT);
                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        apply(record);
                        consumer.commitSync();
                    } catch (RuntimeException exception) {
                        System.err.println(
                                "persistence record failed at offset "
                                        + record.offset()
                                        + ": "
                                        + exception.getMessage());
                        consumer.seek(
                                new org.apache.kafka.common.TopicPartition(
                                        record.topic(), record.partition()),
                                record.offset());
                        break;
                    }
                }
            }
        } catch (org.apache.kafka.common.errors.WakeupException ignored) {
            // close() wakes the consumer to stop the loop.
        } finally {
            consumer.close();
        }
    }

    void apply(ConsumerRecord<String, byte[]> record) {
        try {
            switch (record.topic()) {
                case KafkaTopics.USERS -> applyUser(UserStateEvent.parseFrom(record.value()));
                case KafkaTopics.PERSIST_MESSAGES ->
                        applyMessage(MessagePersist.parseFrom(record.value()));
                case KafkaTopics.PERSIST_NOTIFICATIONS ->
                        applyNotification(NotificationPersist.parseFrom(record.value()));
                case KafkaTopics.ACKS -> applyAck(AckPersist.parseFrom(record.value()));
                default -> {
                }
            }
            metrics.persistConsumed(kind(record.topic()));
        } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
            throw new IllegalStateException("Cannot decode " + record.topic(), exception);
        }
    }

    private static String kind(String topic) {
        return switch (topic) {
            case KafkaTopics.USERS -> "user";
            case KafkaTopics.PERSIST_MESSAGES -> "message";
            case KafkaTopics.PERSIST_NOTIFICATIONS -> "notification";
            case KafkaTopics.ACKS -> "ack";
            default -> "unknown";
        };
    }

    private void applyUser(UserStateEvent event) {
        sink.mergeUser(
                new ChatUser(
                        event.getUser(),
                        event.getOnline(),
                        event.getNotificationsEnabled(),
                        Instant.ofEpochMilli(event.getLastSeenEpochMillis())));
    }

    private void applyMessage(MessagePersist event) {
        ChatMessage message = event.getMessage();
        sink.insertMessageIfAbsent(
                new Message(
                        message.getId(),
                        message.getSender(),
                        message.getText(),
                        Instant.ofEpochMilli(message.getCreatedAtEpochMillis())));
    }

    private void applyNotification(NotificationPersist event) {
        ChatMessage message = event.getMessage();
        Message domainMessage =
                new Message(
                        message.getId(),
                        message.getSender(),
                        message.getText(),
                        Instant.ofEpochMilli(message.getCreatedAtEpochMillis()));
        sink.insertNotificationIfAbsent(
                new Notification(
                        event.getNotificationId(),
                        event.getRecipient(),
                        domainMessage,
                        domainMessage.createdAt()));
    }

    private void applyAck(AckPersist event) {
        Instant at = Instant.now();
        for (long notificationId : event.getNotificationIdsList()) {
            sink.markNotificationDelivered(notificationId, at);
        }
    }

    /**
     * Stops the polling thread.
     */
    public void close() {
        running.set(false);
        if (consumer != null) {
            try {
                consumer.wakeup();
            } catch (IllegalStateException ignored) {
                // The loop already closed the consumer.
            }
        }
        if (thread != null) {
            try {
                thread.join(5000L);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
