package ru.archlabs.chat.api;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;

import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.messaging.KafkaClients;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.proto.messaging.ChatEvent;

/**
 * Consumes {@code chat.events} and fans messages out to local SSE listeners.
 */
public final class KafkaEventStream implements EventStream {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);

    private static final int MAX_DEDUP_IDS = 10000;

    private final org.apache.kafka.clients.consumer.Consumer<String, byte[]> consumer;
    private final ChatMetrics metrics;
    private final Map<String, CopyOnWriteArrayList<Consumer<Message>>> listeners =
            new ConcurrentHashMap<String, CopyOnWriteArrayList<Consumer<Message>>>();
    private final java.util.Set<Long> deliveredIds = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean firstAssignment = new AtomicBoolean(true);
    private final AtomicBoolean running = new AtomicBoolean();
    private Thread thread;

    KafkaEventStream() {
        this.consumer = null;
        this.metrics = new ChatMetrics();
    }

    /**
     * Creates and starts the event consumer.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param metrics metrics registry
     */
    public KafkaEventStream(String bootstrap, ChatMetrics metrics) {
        this.metrics = metrics;
        this.consumer = KafkaClients.consumer(bootstrap, "api-events-" + UUID.randomUUID());
        this.consumer.subscribe(
                List.of(KafkaTopics.EVENTS),
                new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsAssigned(
                            java.util.Collection<TopicPartition> partitions) {
                        if (firstAssignment.compareAndSet(true, false)) {
                            consumer.seekToEnd(partitions);
                        }
                    }

                    @Override
                    public void onPartitionsRevoked(
                            java.util.Collection<TopicPartition> partitions) {
                    }
                });
        running.set(true);
        thread = new Thread(this::loop, "api-events");
        thread.start();
    }

    @Override
    public AutoCloseable subscribe(String user, Consumer<Message> listener) {
        CopyOnWriteArrayList<Consumer<Message>> userListeners =
                listeners.computeIfAbsent(
                        user, key -> new CopyOnWriteArrayList<Consumer<Message>>());
        userListeners.add(listener);
        return () -> {
            userListeners.remove(listener);
            if (userListeners.isEmpty()) {
                listeners.remove(user, userListeners);
            }
        };
    }

    private void loop() {
        try {
            while (running.get()) {
                ConsumerRecords<String, byte[]> records = consumer.poll(POLL_TIMEOUT);
                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        onEvent(ChatEvent.parseFrom(record.value()));
                    } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
                        System.err.println(
                                "cannot decode chat event: " + exception.getMessage());
                    }
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (org.apache.kafka.common.errors.WakeupException ignored) {
            // close() wakes the consumer to stop the loop.
        } finally {
            consumer.close();
        }
    }

    void onEvent(ChatEvent event) {
        long id = event.getMessage().getId();
        if (id > 0L && !deliveredIds.add(id)) {
            return;
        }
        if (deliveredIds.size() > MAX_DEDUP_IDS) {
            deliveredIds.clear();
        }
        metrics.sseEvent();
        Message message =
                new Message(
                        event.getMessage().getId(),
                        event.getMessage().getSender(),
                        event.getMessage().getText(),
                        java.time.Instant.ofEpochMilli(
                                event.getMessage().getCreatedAtEpochMillis()));
        if (event.getBroadcast()) {
            for (CopyOnWriteArrayList<Consumer<Message>> userListeners : listeners.values()) {
                deliver(userListeners, message);
            }
            return;
        }
        CopyOnWriteArrayList<Consumer<Message>> userListeners =
                listeners.get(event.getTargetUser());
        if (userListeners != null) {
            deliver(userListeners, message);
        }
    }

    private static void deliver(
            CopyOnWriteArrayList<Consumer<Message>> userListeners, Message message) {
        for (Consumer<Message> listener : userListeners) {
            listener.accept(message);
        }
    }

    @Override
    public void close() {
        running.set(false);
        if (consumer == null) {
            return;
        }
        try {
            consumer.wakeup();
        } catch (IllegalStateException ignored) {
            // The loop already closed the consumer.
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
