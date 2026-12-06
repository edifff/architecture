package ru.archlabs.chat.api;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

import ru.archlabs.chat.messaging.KafkaClients;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.messaging.Partitions;
import ru.archlabs.proto.messaging.ChatCommand;
import ru.archlabs.proto.messaging.ChatReply;

/**
 * Kafka request/reply bus with correlated pending futures.
 */
public final class KafkaCommandBus implements CommandBus {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);
    private static final long SEND_TIMEOUT_SECONDS = 10L;

    private final Producer<String, byte[]> producer;
    private final Consumer<String, byte[]> consumer;
    private final Map<String, CompletableFuture<ChatReply>> pending =
            new ConcurrentHashMap<String, CompletableFuture<ChatReply>>();
    private final AtomicBoolean running = new AtomicBoolean();
    private Thread thread;

    /**
     * Creates and starts a request/reply bus.
     *
     * @param bootstrap Kafka bootstrap servers
     */
    public KafkaCommandBus(String bootstrap) {
        this.producer = KafkaClients.producer(bootstrap);
        this.consumer =
                KafkaClients.consumer(bootstrap, "api-replies-" + UUID.randomUUID());
        this.consumer.subscribe(
                java.util.List.of(KafkaTopics.REPLIES),
                new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsAssigned(
                            java.util.Collection<TopicPartition> partitions) {
                        consumer.seekToEnd(partitions);
                    }

                    @Override
                    public void onPartitionsRevoked(
                            java.util.Collection<TopicPartition> partitions) {
                    }
                });
        running.set(true);
        thread = new Thread(this::loop, "api-replies");
        thread.start();
    }

    @Override
    public CompletableFuture<ChatReply> submit(ChatCommand command) {
        CompletableFuture<ChatReply> future = new CompletableFuture<ChatReply>();
        pending.put(command.getRequestId(), future);
        int partition =
                Partitions.shardOf(command.getUser(), KafkaTopics.PARTITIONS);
        try {
            producer.send(
                            new ProducerRecord<String, byte[]>(
                                    KafkaTopics.COMMANDS,
                                    partition,
                                    command.getUser(),
                                    command.toByteArray()))
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception exception) {
            pending.remove(command.getRequestId());
            future.completeExceptionally(exception);
        }
        return future;
    }

    private void loop() {
        while (running.get()) {
            ConsumerRecords<String, byte[]> records = consumer.poll(POLL_TIMEOUT);
            for (ConsumerRecord<String, byte[]> record : records) {
                try {
                    ChatReply reply = ChatReply.parseFrom(record.value());
                    CompletableFuture<ChatReply> future = pending.remove(reply.getRequestId());
                    if (future != null) {
                        future.complete(reply);
                    }
                } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
                    throw new IllegalStateException("Cannot decode chat reply", exception);
                }
            }
            if (!records.isEmpty()) {
                consumer.commitSync();
            }
        }
        consumer.close();
    }

    @Override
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
        producer.flush();
        producer.close();
    }
}
