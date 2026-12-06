package ru.archlabs.chat.chat;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import ru.archlabs.chat.messaging.KafkaClients;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.messaging.Partitions;
import ru.archlabs.proto.messaging.ChatCommand;
import ru.archlabs.proto.messaging.ChatReply;

/**
 * Consumes chat commands from the shared consumer group and publishes replies.
 */
public final class ChatCommandWorker {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);
    private static final long SEND_TIMEOUT_SECONDS = 10L;

    private final ChatCommandHandler handler;
    private final Consumer<String, byte[]> consumer;
    private final Producer<String, byte[]> producer;
    private final AtomicBoolean running = new AtomicBoolean();
    private Thread thread;

    /**
     * Creates a command worker.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param handler command handler
     */
    public ChatCommandWorker(String bootstrap, ChatCommandHandler handler) {
        this.handler = Objects.requireNonNull(handler, "handler");
        this.consumer = KafkaClients.consumer(bootstrap, "chat-service");
        this.consumer.subscribe(List.of(KafkaTopics.COMMANDS));
        this.producer = KafkaClients.producer(bootstrap);
    }

    /**
     * Starts the command loop.
     */
    public void start() {
        running.set(true);
        thread = new Thread(this::loop, "chat-commands");
        thread.start();
    }

    private void loop() {
        while (running.get()) {
            ConsumerRecords<String, byte[]> records = consumer.poll(POLL_TIMEOUT);
            for (ConsumerRecord<String, byte[]> record : records) {
                handle(record);
            }
            if (!records.isEmpty()) {
                consumer.commitSync();
            }
        }
        consumer.close();
    }

    private void handle(ConsumerRecord<String, byte[]> record) {
        try {
            ChatCommand command = ChatCommand.parseFrom(record.value());
            ChatReply reply = handler.handle(command);
            int partition = Partitions.shardOf(command.getRequestId(), KafkaTopics.PARTITIONS);
            producer.send(
                            new ProducerRecord<String, byte[]>(
                                    KafkaTopics.REPLIES,
                                    partition,
                                    command.getRequestId(),
                                    reply.toByteArray()))
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
            throw new IllegalStateException("Cannot decode chat command", exception);
        } catch (Exception exception) {
            throw new IllegalStateException("Cannot process chat command", exception);
        }
    }

    /**
     * Stops the command loop.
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
        producer.flush();
        producer.close();
    }
}
