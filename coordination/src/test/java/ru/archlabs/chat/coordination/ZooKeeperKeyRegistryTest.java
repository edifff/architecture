package ru.archlabs.chat.coordination;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

final class ZooKeeperKeyRegistryTest {
    private TestingServer server;
    private ZooKeeperKeyRegistry registry;
    private CuratorFramework observer;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
        registry = ZooKeeperKeyRegistry.connect(server.getConnectString());
        observer = ZooKeeperClients.connect(server.getConnectString());
    }

    @AfterEach
    void tearDown() throws Exception {
        observer.close();
        registry.close();
        server.close();
    }

    @Test
    void createsKeyOnceAndReadsItsOwner() throws Exception {
        Assertions.assertTrue(registry.createKey("alice"));
        Assertions.assertFalse(registry.createKey("alice"));
        Assertions.assertTrue(registry.owner("alice").isEmpty());

        assign("alice", "chat-1");

        Assertions.assertEquals(Optional.of("chat-1"), registry.owner("alice"));
    }

    @Test
    void keepsAssignmentsAcrossClients() throws Exception {
        registry.createKey("alice");
        assign("alice", "chat-2");
        registry.close();
        registry = ZooKeeperKeyRegistry.connect(server.getConnectString());

        Assertions.assertEquals(Optional.of("chat-2"), registry.owner("alice"));
    }

    @Test
    void deletesOnlyPendingKeys() throws Exception {
        registry.createKey("alice");
        Assertions.assertTrue(registry.deletePendingKey("alice"));
        Assertions.assertTrue(registry.owner("alice").isEmpty());

        registry.createKey("bob");
        assign("bob", "chat-1");
        Assertions.assertFalse(registry.deletePendingKey("bob"));
        Assertions.assertEquals(Optional.of("chat-1"), registry.owner("bob"));
    }

    @Test
    void listsOnlyLiveServicesWithTheirLoads() {
        try (ZooKeeperServiceLoadPublisher first =
                        ZooKeeperServiceLoadPublisher.register(
                                server.getConnectString(), "chat-1", "chat-1", 9091);
                ZooKeeperServiceLoadPublisher second =
                        ZooKeeperServiceLoadPublisher.register(
                                server.getConnectString(), "chat-2", "chat-2", 9091)) {
            first.publish(4);
            second.publish(1);

            List<ChatServiceNode> nodes =
                    registry.services(List.of("chat-1", "chat-2", "chat-3"));

            Assertions.assertEquals(2, nodes.size());
            Assertions.assertEquals(4, byId(nodes, "chat-1").onlineUsers());
            Assertions.assertEquals(1, byId(nodes, "chat-2").onlineUsers());
            Assertions.assertEquals("chat-1", byId(nodes, "chat-1").host());
            Assertions.assertEquals(9091, byId(nodes, "chat-1").port());
        }
    }

    @Test
    void acceptsKeysThatAreNotValidZooKeeperPaths() throws Exception {
        String key = "user with space/юзер";

        Assertions.assertTrue(registry.createKey(key));
        assign(key, "chat-1");

        Assertions.assertEquals(Optional.of("chat-1"), registry.owner(key));
    }

    private void assign(String key, String serviceId) throws Exception {
        observer.setData()
                .forPath(
                        RegistryPaths.keyNode(key),
                        serviceId.getBytes(StandardCharsets.UTF_8));
    }

    private static ChatServiceNode byId(List<ChatServiceNode> nodes, String id) {
        return nodes.stream()
                .filter(node -> node.id().equals(id))
                .findFirst()
                .orElseThrow();
    }
}
