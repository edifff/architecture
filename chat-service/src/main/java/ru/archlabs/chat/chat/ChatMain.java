package ru.archlabs.chat.chat;

import java.time.Clock;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.messaging.TopicInitializer;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.chat.metrics.MetricsHttpServer;
import ru.archlabs.chat.service.ChatServerImpl;

/**
 * Domain layer container: Kafka commands in, asynchronous persistence out.
 */
public final class ChatMain {
    private static final String CHAT_PREFIX = "chat ";
    private static final String METRICS_PATH = "/metrics";
    private static final String METRICS_URL = " metrics: http://localhost:";
    private static final String COLON = ":";
    private static final String CHAT_METRICS_PORT = "CHAT_METRICS_PORT";
    private static final String STORAGE_HOST = "STORAGE_HOST";
    private static final String STORAGE_PORT = "STORAGE_PORT";
    private static final String LOCALHOST = "localhost";

    private ChatMain() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "");
        if (!bootstrap.isBlank()) {
            int metricsPort = intEnv(CHAT_METRICS_PORT, 9101);
            String chatId = System.getenv().getOrDefault("CHAT_ID", "chat-1");
            String storageTargets =
                    System.getenv()
                            .getOrDefault(
                                    "STORAGE_TARGETS",
                                    System.getenv().getOrDefault(STORAGE_HOST, LOCALHOST)
                                            + COLON
                                            + intEnv(STORAGE_PORT, 9092));
            runKafka(bootstrap, chatId, metricsPort, storageTargets);
            return;
        }
        runLegacy();
    }

    private static void runLegacy() throws Exception {
        int port = intEnv("CHAT_PORT", 9091);
        int metricsPort = intEnv(CHAT_METRICS_PORT, 9101);
        int shardIndex = intEnv("SHARD_INDEX", 0);
        String shardId = System.getenv().getOrDefault("SHARD_ID", "chat-" + shardIndex);
        String storageHost = System.getenv().getOrDefault(STORAGE_HOST, LOCALHOST);
        int storagePort = intEnv(STORAGE_PORT, 9092);
        ManagedChannel channel =
                ManagedChannelBuilder.forAddress(storageHost, storagePort).usePlaintext().build();
        ChatServerImpl server = new ChatServerImpl(new GrpcChatStorage(channel));
        Server grpc =
                ServerBuilder.forPort(port)
                        .addService(new ChatGrpcService(server, shardId))
                        .build()
                        .start();
        MetricsHttpServer metrics = new MetricsHttpServer(server.metrics(), metricsPort);
        metrics.start();
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    grpc.shutdownNow();
                                    metrics.close();
                                    server.close();
                                    channel.shutdownNow();
                                }));
        System.out.println(CHAT_PREFIX + shardId + " gRPC: localhost:" + port);
        System.out.println(CHAT_PREFIX + shardId + METRICS_URL + metricsPort + METRICS_PATH);
        grpc.awaitTermination();
    }

    private static void runKafka(
            String bootstrap, String chatId, int metricsPort, String storageTargets)
            throws Exception {
        int partitions = intEnv("CHAT_PARTITIONS", KafkaTopics.PARTITIONS);
        TopicInitializer.ensureTopics(bootstrap, partitions);
        ShardedChatStorage reads = ShardedChatStorage.fromSpec(storageTargets);
        UserStateStore state = new UserStateStore();
        ChatMetrics chatMetrics = new ChatMetrics();
        KafkaPersistencePublisher persistence =
                new KafkaPersistencePublisher(bootstrap, partitions, chatMetrics);
        LocalWriteModelChatStorage storage =
                new LocalWriteModelChatStorage(reads, state, persistence, Clock.systemUTC());
        ChatServerImpl server =
                new ChatServerImpl(
                        storage,
                        chatMetrics,
                        Clock.systemUTC(),
                        ChatServerImpl.DeliveryMode.EVENT_STREAM);
        KafkaEventPublisher events = new KafkaEventPublisher(bootstrap, partitions);
        ChatCommandHandler handler = new ChatCommandHandler(server, storage, events);
        UserStateConsumer stateConsumer = new UserStateConsumer(bootstrap, chatId, state);
        ChatCommandWorker worker = new ChatCommandWorker(bootstrap, handler);
        MetricsHttpServer metrics =
                new MetricsHttpServer(chatMetrics, metricsPort);
        stateConsumer.start();
        worker.start();
        metrics.start();
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    worker.close();
                                    stateConsumer.close();
                                    persistence.close();
                                    events.close();
                                    reads.close();
                                    server.close();
                                    metrics.close();
                                }));
        System.out.println(CHAT_PREFIX + chatId + " kafka: " + bootstrap);
        System.out.println(CHAT_PREFIX + chatId + " storage: " + storageTargets);
        System.out.println(CHAT_PREFIX + chatId + METRICS_URL + metricsPort + METRICS_PATH);
        Thread.currentThread().join();
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value);
    }
}
