package ru.archlabs.chat.chat;

import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import ru.archlabs.chat.domain.ChatInternalException;
import ru.archlabs.chat.messaging.KafkaClients;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.messaging.Partitions;
import ru.archlabs.proto.messaging.ChatEvent;

/**
 * Kafka-backed event publisher.
 */
public final class KafkaEventPublisher implements EventPublisher {
    private static final long SEND_TIMEOUT_SECONDS = 10L;

    private final Producer<String, byte[]> producer;
    private final int partitions;

    /**
     * Creates an event publisher.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param partitions partition count
     */
    public KafkaEventPublisher(String bootstrap, int partitions) {
        this(KafkaClients.producer(bootstrap), partitions);
    }

    KafkaEventPublisher(Producer<String, byte[]> producer, int partitions) {
        this.producer = producer;
        this.partitions = partitions;
    }

    @Override
    public void publish(String key, ChatEvent event) {
        int partition = Partitions.shardOf(key, partitions);
        try {
            producer.send(
                            new ProducerRecord<String, byte[]>(
                                    KafkaTopics.EVENTS, partition, key, event.toByteArray()))
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new ChatInternalException("Cannot publish chat event", exception);
        }
    }

    /**
     * Flushes and closes the producer.
     */
    public void close() {
        producer.flush();
        producer.close();
    }
}
