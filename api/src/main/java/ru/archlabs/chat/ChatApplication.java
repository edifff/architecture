package ru.archlabs.chat;

import java.time.Duration;

import ru.archlabs.chat.api.ChatFacades;
import ru.archlabs.chat.api.ChatGateway;
import ru.archlabs.chat.api.GrpcChatGateway;
import ru.archlabs.chat.api.KafkaChatGateway;
import ru.archlabs.chat.api.ShardedChatGateway;
import ru.archlabs.chat.api.ZooKeeperShardSelector;
import ru.archlabs.chat.coordination.KeyRegistry;
import ru.archlabs.chat.coordination.ZooKeeperKeyRegistry;
import ru.archlabs.chat.http.ChatHttpServer;
import ru.archlabs.chat.messaging.KafkaTopics;
import ru.archlabs.chat.messaging.TopicInitializer;
import ru.archlabs.chat.metrics.MetricsHttpServer;

/**
 * Input container: Netty HTTP/SSE over Kafka, gRPC, deterministic shards or ZooKeeper.
 */
public final class ChatApplication {
    private static final String CHAT_SHARDS_PREFIX = "chat shards: ";
    private static final String METRICS_URL = "metrics: http://localhost:";

    private ChatApplication() {
    }

    public static void main(String[] args) throws Exception {
        String chatHost = System.getenv().getOrDefault("CHAT_HOST", "localhost");
        int chatPort = intEnv("CHAT_PORT", 9091);
        int httpPort = intEnv("ARCHLABS_HTTP_PORT", 8080);
        int metricsPort = intEnv("ARCHLABS_METRICS_PORT", 9100);
        ChatGateway gateway = createGateway(chatHost, chatPort);
        ChatHttpServer http = new ChatHttpServer(ChatFacades.over(gateway), httpPort);
        MetricsHttpServer metrics = new MetricsHttpServer(gateway.metrics(), metricsPort);
        http.start();
        metrics.start();
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    http.close();
                                    metrics.close();
                                    gateway.close();
                                }));
        System.out.println("HTTP: " + http.baseUri());
        System.out.println(METRICS_URL + metrics.port() + "/metrics");
        System.out.println("chat target: " + chatHost + ":" + chatPort);
        Thread.currentThread().join();
    }

    private static ChatGateway createGateway(String chatHost, int chatPort) {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "");
        if (!bootstrap.isBlank()) {
            int partitions = intEnv("CHAT_PARTITIONS", KafkaTopics.PARTITIONS);
            int timeout = intEnv("CHAT_REPLY_TIMEOUT_MS", 10000);
            TopicInitializer.ensureTopics(bootstrap, partitions);
            return new KafkaChatGateway(bootstrap, partitions, Duration.ofMillis(timeout));
        }
        String shardSpec = System.getenv().getOrDefault("CHAT_SHARDS", "");
        String zooKeeper = System.getenv().getOrDefault("ZOOKEEPER_CONNECT", "");
        int assignmentTimeout = intEnv("CHAT_ASSIGNMENT_TIMEOUT_MS", 5000);
        if (shardSpec.isBlank()) {
            return new GrpcChatGateway(chatHost, chatPort);
        }
        if (zooKeeper.isBlank()) {
            System.out.println(CHAT_SHARDS_PREFIX + shardSpec + " (deterministic)");
            return ShardedChatGateway.fromSpec(shardSpec);
        }
        KeyRegistry registry = ZooKeeperKeyRegistry.connect(zooKeeper);
        System.out.println(CHAT_SHARDS_PREFIX + shardSpec + " (zookeeper " + zooKeeper + ")");
        return ShardedChatGateway.fromSpec(
                shardSpec,
                new ZooKeeperShardSelector(registry, Duration.ofMillis(assignmentTimeout)));
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value);
    }
}
