package ru.archlabs.chat.storage;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.messaging.TopicInitializer;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.chat.metrics.MetricsHttpServer;

/**
 * Storage layer container: PostgreSQL behind the storage gRPC contract.
 */
public final class StorageMain {
    private static final String POSTGRES_USER = "postgres";

    private StorageMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = intEnv("STORAGE_PORT", 9092);
        int metricsPort = intEnv("STORAGE_METRICS_PORT", 9102);
        int shardIndex = intEnv("SHARD_INDEX", 0);
        int shardCount = intEnv("SHARD_COUNT", 1);
        String shardId = System.getenv().getOrDefault("SHARD_ID", "storage-" + shardIndex);
        String dbUrl =
                System.getenv()
                        .getOrDefault(
                                "ARCHLABS_DB_URL",
                                "jdbc:postgresql://localhost:5432/chat-" + shardIndex);
        String dbUser = System.getenv().getOrDefault("ARCHLABS_DB_USER", POSTGRES_USER);
        String dbPassword = System.getenv().getOrDefault("ARCHLABS_DB_PASSWORD", POSTGRES_USER);
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "");

        PostgresChatStorage storage =
                new PostgresChatStorage(dbUrl, dbUser, dbPassword, shardIndex, shardCount);
        storage.initialize();
        storage.resetOnlineUsers();
        ChatMetrics metrics = new ChatMetrics();
        Server server =
                ServerBuilder.forPort(port)
                        .addService(new StorageGrpcService(storage, metrics))
                        .build()
                        .start();
        MetricsHttpServer metricsServer = new MetricsHttpServer(metrics, metricsPort);
        metricsServer.start();
        KafkaPersistenceConsumer persistence =
                startPersistence(bootstrap, shardIndex, storage, metrics);
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    if (persistence != null) {
                                        persistence.close();
                                    }
                                    server.shutdownNow();
                                    metricsServer.close();
                                    storage.close();
                                }));

        String label = "storage " + shardId + " ";
        System.out.println(label + "gRPC: localhost:" + port);
        System.out.println(label + "metrics: http://localhost:" + metricsPort + "/metrics");
        System.out.println(label + "database: " + dbUrl);
        server.awaitTermination();
    }

    private static KafkaPersistenceConsumer startPersistence(
            String bootstrap, int shardIndex, PersistenceSink sink, ChatMetrics metrics) {
        if (bootstrap == null || bootstrap.isBlank()) {
            return null;
        }
        TopicInitializer.ensureTopics(bootstrap, KafkaTopics.PARTITIONS);
        KafkaPersistenceConsumer consumer =
                new KafkaPersistenceConsumer(sink, bootstrap, shardIndex, metrics);
        consumer.start();
        return consumer;
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value);
    }
}
