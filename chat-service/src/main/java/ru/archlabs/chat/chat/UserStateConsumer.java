package ru.archlabs.chat.chat;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;

import ru.archlabs.chat.messaging.KafkaClients;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.proto.messaging.UserStateEvent;

/**
 * Replays the compacted user topic into a worker-local projection.
 */
public final class UserStateConsumer {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);

    private final UserStateStore store;
    private final Consumer<String, byte[]> consumer;
    private final AtomicBoolean running = new AtomicBoolean();
    private Thread thread;

    /**
     * Creates a user-state consumer with a fresh group so the compacted topic is replayed.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param chatId worker id
     * @param store local projection
     */
    public UserStateConsumer(String bootstrap, String chatId, UserStateStore store) {
        this.store = Objects.requireNonNull(store, "store");
        this.consumer =
                KafkaClients.consumer(
                        bootstrap, "chat-state-" + chatId + "-" + UUID.randomUUID());
        this.consumer.subscribe(List.of(KafkaTopics.USERS));
    }

    /**
     * Starts the replay thread.
     */
    public void start() {
        running.set(true);
        thread = new Thread(this::loop, "chat-user-state");
        thread.start();
    }

    private void loop() {
        while (running.get()) {
            ConsumerRecords<String, byte[]> records = consumer.poll(POLL_TIMEOUT);
            for (ConsumerRecord<String, byte[]> record : records) {
                try {
                    store.onEvent(UserStateEvent.parseFrom(record.value()));
                } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
                    throw new IllegalStateException("Cannot decode user-state event", exception);
                }
            }
            if (!records.isEmpty()) {
                consumer.commitSync();
            }
        }
        consumer.close();
    }

    /**
     * Stops the replay thread.
     */
    public void close() {
        running.set(false);
        consumer.wakeup();
        if (thread != null) {
            try {
                thread.join(5000L);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
