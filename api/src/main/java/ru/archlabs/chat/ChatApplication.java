package ru.archlabs.chat;

import java.time.Duration;

import ru.archlabs.chat.api.ChatFacades;
import ru.archlabs.chat.api.ChatGateway;
import ru.archlabs.chat.api.GrpcChatGateway;
import ru.archlabs.chat.api.ShardedChatGateway;
import ru.archlabs.chat.api.ZooKeeperShardSelector;
import ru.archlabs.chat.coordination.KeyRegistry;
import ru.archlabs.chat.coordination.ZooKeeperKeyRegistry;
import ru.archlabs.chat.http.ChatHttpServer;
import ru.archlabs.chat.metrics.MetricsHttpServer;

/**
 * Input container: Netty HTTP/SSE over one chat layer, a deterministic set of chat
 * shards, or a ZooKeeper-elected set of chat shards.
 */
public final class ChatApplication {
    private static final String CHAT_SHARDS_PREFIX = "chat shards: ";

    private ChatApplication() {
    }

    public static void main(String[] args) throws Exception {
        String chatHost = System.getenv().getOrDefault("CHAT_HOST", "localhost");
        int chatPort = intEnv("CHAT_PORT", 9091);
        int httpPort = intEnv("ARCHLABS_HTTP_PORT", 8080);
        int metricsPort = intEnv("ARCHLABS_METRICS_PORT", 9100);
        String shardSpec = System.getenv().getOrDefault("CHAT_SHARDS", "");
        String zooKeeper = System.getenv().getOrDefault("ZOOKEEPER_CONNECT", "");
        int assignmentTimeout = intEnv("CHAT_ASSIGNMENT_TIMEOUT_MS", 5000);

        ChatGateway gateway;
        if (shardSpec.isBlank()) {
            gateway = new GrpcChatGateway(chatHost, chatPort);
        } else if (zooKeeper.isBlank()) {
            gateway = ShardedChatGateway.fromSpec(shardSpec);
        } else {
            KeyRegistry registry = ZooKeeperKeyRegistry.connect(zooKeeper);
            gateway =
                    ShardedChatGateway.fromSpec(
                            shardSpec,
                            new ZooKeeperShardSelector(
                                    registry, Duration.ofMillis(assignmentTimeout)));
        }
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
        System.out.println("metrics: http://localhost:" + metrics.port() + "/metrics");
        if (shardSpec.isBlank()) {
            System.out.println("chat target: " + chatHost + ":" + chatPort);
        } else if (zooKeeper.isBlank()) {
            System.out.println(CHAT_SHARDS_PREFIX + shardSpec + " (deterministic)");
        } else {
            System.out.println(
                    CHAT_SHARDS_PREFIX + shardSpec + " (zookeeper " + zooKeeper + ")");
        }
        Thread.currentThread().join();
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value);
    }
}
