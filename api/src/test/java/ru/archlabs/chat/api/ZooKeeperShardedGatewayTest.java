package ru.archlabs.chat.api;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;

import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.chat.ChatGrpcService;
import ru.archlabs.chat.coordination.KeyRegistry;
import ru.archlabs.chat.coordination.ZooKeeperKeyElection;
import ru.archlabs.chat.coordination.ZooKeeperKeyRegistry;
import ru.archlabs.chat.coordination.ZooKeeperServiceLoadPublisher;
import ru.archlabs.chat.domain.ChatUnavailableException;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.chat.service.ChatServerImpl;
import ru.archlabs.chat.storage.InMemoryChatStorage;

final class ZooKeeperShardedGatewayTest {
    private static final List<String> SHARDS = List.of("chat-0", "chat-1", "chat-2");
    private static final int CAPACITY = 10;
    private static final long VOTE_WINDOW_MILLIS = 150L;

    private final List<ChatServerImpl> domains = new ArrayList<ChatServerImpl>();
    private final List<Server> servers = new ArrayList<Server>();
    private final List<ZooKeeperServiceLoadPublisher> publishers =
            new ArrayList<ZooKeeperServiceLoadPublisher>();
    private final List<ZooKeeperKeyElection> elections =
            new ArrayList<ZooKeeperKeyElection>();
    private final List<AtomicInteger> loads = new ArrayList<AtomicInteger>();

    private TestingServer zooKeeper;
    private ShardedChatGateway gateway;

    @BeforeEach
    void setUp() throws Exception {
        zooKeeper = new TestingServer();
        List<ChatShard> shards = new ArrayList<ChatShard>();
        Clock clock = Clock.systemUTC();
        for (int index = 0; index < SHARDS.size(); index++) {
            String name = InProcessServerBuilder.generateName();
            ChatServerImpl domain =
                    new ChatServerImpl(
                            new InMemoryChatStorage(index, SHARDS.size()),
                            new ChatMetrics(),
                            clock);
            domains.add(domain);
            servers.add(
                    InProcessServerBuilder.forName(name)
                            .directExecutor()
                            .addService(new ChatGrpcService(domain, SHARDS.get(index)))
                            .build()
                            .start());
            ManagedChannel channel =
                    InProcessChannelBuilder.forName(name).directExecutor().build();
            shards.add(ChatShard.over(SHARDS.get(index), channel));
        }
        for (String shard : SHARDS) {
            publishers.add(
                    ZooKeeperServiceLoadPublisher.register(
                            zooKeeper.getConnectString(), shard, shard, 9091));
        }
        for (int index = 0; index < SHARDS.size(); index++) {
            AtomicInteger load = new AtomicInteger(index == 0 ? 0 : 5);
            loads.add(load);
            elections.add(
                    ZooKeeperKeyElection.start(
                            zooKeeper.getConnectString(),
                            SHARDS.get(index),
                            load::get,
                            CAPACITY,
                            VOTE_WINDOW_MILLIS));
        }
        KeyRegistry registry = ZooKeeperKeyRegistry.connect(zooKeeper.getConnectString());
        gateway =
                new ShardedChatGateway(
                        shards,
                        new ZooKeeperShardSelector(registry, Duration.ofSeconds(2)));
    }

    @AfterEach
    void tearDown() throws Exception {
        gateway.close();
        for (ZooKeeperKeyElection election : elections) {
            election.close();
        }
        for (ZooKeeperServiceLoadPublisher publisher : publishers) {
            publisher.close();
        }
        for (Server server : servers) {
            server.shutdownNow();
        }
        for (ChatServerImpl domain : domains) {
            domain.close();
        }
        zooKeeper.close();
    }

    @Test
    void serversVoteAndFacadeRoutesTheKey() {
        Assertions.assertEquals("chat-0", gateway.shardAssignment("alice").shard());

        gateway.connect("alice");
        gateway.send("alice", "elected service");
        List<Message> history = gateway.history("alice", 10);
        Assertions.assertEquals("elected service", history.get(0).text());
    }

    @Test
    void newKeysUseCurrentServerLoads() {
        loads.get(0).set(5);
        loads.get(1).set(1);
        loads.get(2).set(5);

        Assertions.assertEquals("chat-1", gateway.shardAssignment("bob").shard());
    }

    @Test
    void keepsAssignmentAcrossFacadeRestart() {
        String assigned = gateway.shardAssignment("alice").shard();

        try (KeyRegistry registry =
                ZooKeeperKeyRegistry.connect(zooKeeper.getConnectString())) {
            ShardSelector selector =
                    new ZooKeeperShardSelector(registry, Duration.ofSeconds(1));
            Assertions.assertEquals(assigned, selector.select("alice", SHARDS));
        }
    }

    @Test
    void failsWhenEveryServiceIsFull() {
        for (AtomicInteger load : loads) {
            load.set(CAPACITY);
        }

        try (KeyRegistry registry =
                ZooKeeperKeyRegistry.connect(zooKeeper.getConnectString())) {
            ShardSelector selector =
                    new ZooKeeperShardSelector(registry, Duration.ofMillis(100));
            Assertions.assertThrows(
                    ChatUnavailableException.class, () -> selector.select("gina", SHARDS));
        }
    }
}
