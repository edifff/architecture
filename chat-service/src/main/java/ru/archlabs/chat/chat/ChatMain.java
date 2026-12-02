package ru.archlabs.chat.chat;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import ru.archlabs.chat.coordination.ZooKeeperKeyElection;
import ru.archlabs.chat.coordination.ZooKeeperServiceLoadPublisher;
import ru.archlabs.chat.metrics.MetricsHttpServer;
import ru.archlabs.chat.service.ChatServerImpl;

/**
 * Domain layer container: gRPC in, gRPC storage out.
 */
public final class ChatMain {
    private static final long LOAD_REPORT_SECONDS = 1L;
    private static final String COLON = ":";

    private ChatMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = intEnv("CHAT_PORT", 9091);
        int metricsPort = intEnv("CHAT_METRICS_PORT", 9101);
        int shardIndex = intEnv("SHARD_INDEX", 0);
        String shardId = System.getenv().getOrDefault("SHARD_ID", "chat-" + shardIndex);
        String storageHost = System.getenv().getOrDefault("STORAGE_HOST", "localhost");
        int storagePort = intEnv("STORAGE_PORT", 9092);
        String zooKeeper = System.getenv().getOrDefault("ZOOKEEPER_CONNECT", "");
        String advertiseHost = System.getenv().getOrDefault("CHAT_ADVERTISE_HOST", shardId);
        int capacity = intEnv("CHAT_CAPACITY", 100);

        ManagedChannel channel =
                ManagedChannelBuilder.forAddress(storageHost, storagePort).usePlaintext().build();
        GrpcChatStorage storage = new GrpcChatStorage(channel);
        ChatServerImpl server = new ChatServerImpl(storage);
        ZooKeeperServiceLoadPublisher loadPublisher =
                startLoadPublisher(zooKeeper, shardId, advertiseHost, port);
        ScheduledExecutorService loadReporter = startLoadReporter(server, loadPublisher);
        Server grpc =
                ServerBuilder.forPort(port)
                        .addService(new ChatGrpcService(server, shardId))
                        .build()
                        .start();
        ZooKeeperKeyElection election = startElection(zooKeeper, shardId, server, capacity);
        MetricsHttpServer metricsServer = new MetricsHttpServer(server.metrics(), metricsPort);
        metricsServer.start();
        installShutdownHook(
                loadReporter, loadPublisher, election, grpc, metricsServer, server, channel);

        String label = "chat " + shardId + " ";
        System.out.println(label + "gRPC: localhost:" + port);
        System.out.println(label + "metrics: http://localhost:" + metricsPort + "/metrics");
        System.out.println(
                label + "storage target: " + storageHost + COLON + storagePort);
        if (loadPublisher != null) {
            System.out.println(
                    label
                            + "zookeeper: "
                            + zooKeeper
                            + " as "
                            + advertiseHost
                            + COLON
                            + port
                            + ", capacity "
                            + capacity);
        }
        grpc.awaitTermination();
    }

    private static void installShutdownHook(
            ScheduledExecutorService loadReporter,
            ZooKeeperServiceLoadPublisher loadPublisher,
            ZooKeeperKeyElection election,
            Server grpc,
            MetricsHttpServer metricsServer,
            ChatServerImpl server,
            ManagedChannel channel) {
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    if (election != null) {
                                        election.close();
                                    }
                                    if (loadReporter != null) {
                                        loadReporter.shutdownNow();
                                    }
                                    if (loadPublisher != null) {
                                        loadPublisher.close();
                                    }
                                    grpc.shutdownNow();
                                    metricsServer.close();
                                    server.close();
                                    channel.shutdownNow();
                                }));
    }

    private static ZooKeeperServiceLoadPublisher startLoadPublisher(
            String connectString, String shardId, String host, int port) {
        if (connectString == null || connectString.isBlank()) {
            return null;
        }
        return ZooKeeperServiceLoadPublisher.register(connectString, shardId, host, port);
    }

    private static ZooKeeperKeyElection startElection(
            String connectString, String shardId, ChatServerImpl server, int capacity) {
        if (connectString == null || connectString.isBlank()) {
            return null;
        }
        return ZooKeeperKeyElection.start(
                connectString, shardId, () -> (int) server.metrics().onlineUsers(), capacity);
    }

    private static ScheduledExecutorService startLoadReporter(
            ChatServerImpl server, ZooKeeperServiceLoadPublisher publisher) {
        if (publisher == null) {
            return null;
        }
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        AtomicInteger lastLoad = new AtomicInteger(-1);
        scheduler.scheduleAtFixedRate(
                () -> reportLoad(server, publisher, lastLoad),
                0L,
                LOAD_REPORT_SECONDS,
                TimeUnit.SECONDS);
        return scheduler;
    }

    private static void reportLoad(
            ChatServerImpl server,
            ZooKeeperServiceLoadPublisher publisher,
            AtomicInteger lastLoad) {
        int load = (int) server.metrics().onlineUsers();
        if (lastLoad.getAndSet(load) == load) {
            return;
        }
        try {
            publisher.publish(load);
        } catch (RuntimeException exception) {
            lastLoad.set(-1);
            System.err.println("zookeeper load publish failed: " + exception.getMessage());
        }
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value);
    }
}
