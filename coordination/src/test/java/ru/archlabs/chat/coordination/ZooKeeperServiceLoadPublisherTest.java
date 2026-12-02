package ru.archlabs.chat.coordination;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

final class ZooKeeperServiceLoadPublisherTest {
    private TestingServer server;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
    }

    @AfterEach
    void tearDown() throws Exception {
        server.close();
    }

    @Test
    void publishesEphemeralNodeWithCurrentLoad() throws Exception {
        try (ZooKeeperServiceLoadPublisher publisher =
                ZooKeeperServiceLoadPublisher.register(
                        server.getConnectString(), "chat-1", "chat-1", 9091)) {
            publisher.publish(3);

            try (ZooKeeperKeyRegistry observer =
                    ZooKeeperKeyRegistry.connect(server.getConnectString())) {
                List<ChatServiceNode> nodes = observer.services(List.of("chat-1"));

                Assertions.assertEquals(1, nodes.size());
                Assertions.assertEquals("chat-1", nodes.get(0).id());
                Assertions.assertEquals("chat-1", nodes.get(0).host());
                Assertions.assertEquals(9091, nodes.get(0).port());
                Assertions.assertEquals(3, nodes.get(0).onlineUsers());
            }
        }

        try (ZooKeeperKeyRegistry observer =
                ZooKeeperKeyRegistry.connect(server.getConnectString())) {
            Assertions.assertTrue(awaitGone(observer, "chat-1"));
        }
    }

    private static boolean awaitGone(ZooKeeperKeyRegistry registry, String id)
            throws InterruptedException {
        for (int attempt = 0; attempt < 50; attempt++) {
            if (registry.services(List.of(id)).isEmpty()) {
                return true;
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        return false;
    }
}
