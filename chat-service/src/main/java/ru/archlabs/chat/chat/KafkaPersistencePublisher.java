package ru.archlabs.chat.chat;

import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import ru.archlabs.chat.domain.ChatInternalException;
import ru.archlabs.chat.messaging.KafkaClients;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.messaging.Partitions;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.proto.messaging.AckPersist;
import ru.archlabs.proto.messaging.MessagePersist;
import ru.archlabs.proto.messaging.NotificationPersist;
import ru.archlabs.proto.messaging.UserStateEvent;

/**
 * Kafka-backed persistence publisher with explicit FNV partitions.
 */
public final class KafkaPersistencePublisher implements PersistencePublisher {
    private static final long SEND_TIMEOUT_SECONDS = 10L;

    private final Producer<String, byte[]> producer;
    private final int partitions;
    private final ChatMetrics metrics;

    /**
     * Creates a publisher.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param partitions partition count
     * @param metrics metrics registry
     */
    public KafkaPersistencePublisher(String bootstrap, int partitions, ChatMetrics metrics) {
        this(KafkaClients.producer(bootstrap), partitions, metrics);
    }

    KafkaPersistencePublisher(
            Producer<String, byte[]> producer, int partitions, ChatMetrics metrics) {
        this.producer = producer;
        this.partitions = partitions;
        this.metrics = metrics;
    }

    @Override
    public void user(String key, UserStateEvent event) {
        send(KafkaTopics.USERS, key, event.toByteArray());
        metrics.persistProduced("user");
    }

    @Override
    public void message(String key, MessagePersist event) {
        send(KafkaTopics.PERSIST_MESSAGES, key, event.toByteArray());
        metrics.persistProduced("message");
    }

    @Override
    public void notification(String key, NotificationPersist event) {
        send(KafkaTopics.PERSIST_NOTIFICATIONS, key, event.toByteArray());
        metrics.persistProduced("notification");
    }

    @Override
    public void ack(String key, AckPersist event) {
        send(KafkaTopics.ACKS, key, event.toByteArray());
        metrics.persistProduced("ack");
    }

    /**
     * Flushes and closes the producer.
     */
    public void close() {
        producer.flush();
        producer.close();
    }

    private void send(String topic, String key, byte[] value) {
        int partition = Partitions.shardOf(key, partitions);
        try {
            producer.send(new ProducerRecord<String, byte[]>(topic, partition, key, value))
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new ChatInternalException("Cannot publish to " + topic, exception);
        }
    }
}
