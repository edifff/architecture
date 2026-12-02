package ru.archlabs.chat.coordination;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

final class ZooKeeperKeyElectionTest {
    private static final int CAPACITY = 10;
    private static final long VOTE_WINDOW_MILLIS = 150L;

    private final List<ZooKeeperKeyElection> elections = new ArrayList<ZooKeeperKeyElection>();
    private TestingServer server;
    private ZooKeeperKeyRegistry registry;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
        registry = ZooKeeperKeyRegistry.connect(server.getConnectString());
    }

    @AfterEach
    void tearDown() throws Exception {
        for (ZooKeeperKeyElection election : elections) {
            election.close();
        }
        registry.close();
        server.close();
    }

    @Test
    void leastLoadedEligibleServiceWins() {
        start("chat-1", 5);
        start("chat-2", 1);
        start("chat-3", 4);

        registry.createKey("alice");

        Assertions.assertEquals(Optional.of("chat-2"), awaitOwner("alice"));
    }

    @Test
    void newKeysUseTheCurrentLoad() {
        AtomicInteger first = start("chat-1", 5);
        AtomicInteger second = start("chat-2", 1);
        start("chat-3", 4);

        registry.createKey("alice");
        Assertions.assertEquals(Optional.of("chat-2"), awaitOwner("alice"));

        first.set(1);
        second.set(5);
        registry.createKey("bob");

        Assertions.assertEquals(Optional.of("chat-1"), awaitOwner("bob"));
    }

    @Test
    void fullServiceDoesNotVote() {
        start("chat-1", CAPACITY);
        start("chat-2", 2);

        registry.createKey("alice");

        Assertions.assertEquals(Optional.of("chat-2"), awaitOwner("alice"));
    }

    @Test
    void fullServiceCannotWinAlone() throws Exception {
        start("chat-1", CAPACITY);

        registry.createKey("alice");
        TimeUnit.MILLISECONDS.sleep(VOTE_WINDOW_MILLIS * 3);

        Assertions.assertTrue(registry.owner("alice").isEmpty());
    }

    @Test
    void allFullServicesLeaveTheKeyUnassigned() throws Exception {
        start("chat-1", CAPACITY);
        start("chat-2", CAPACITY);

        registry.createKey("alice");
        TimeUnit.MILLISECONDS.sleep(VOTE_WINDOW_MILLIS * 3);

        Assertions.assertTrue(registry.owner("alice").isEmpty());
    }

    @Test
    void exactlyOneServiceWinsUnderConcurrency() {
        start("chat-1", 5);
        start("chat-2", 4);
        start("chat-3", 3);
        start("chat-4", 2);
        start("chat-5", 1);

        registry.createKey("alice");

        Assertions.assertEquals(Optional.of("chat-5"), awaitOwner("alice"));
    }

    @Test
    void recoversWhenTheKeyRootIsRecreated() throws Exception {
        start("chat-1", 1);

        try (CuratorFramework admin =
                ZooKeeperClients.connect(server.getConnectString())) {
            admin.delete().deletingChildrenIfNeeded().forPath(RegistryPaths.KEYS);
        }
        registry.createKey("alice");

        Assertions.assertEquals(Optional.of("chat-1"), awaitOwner("alice"));
    }

    @Test
    void reelectsAfterPendingKeyIsDeleted() throws Exception {
        AtomicInteger load = start("chat-1", CAPACITY);

        registry.createKey("alice");
        TimeUnit.MILLISECONDS.sleep(VOTE_WINDOW_MILLIS * 3);
        Assertions.assertTrue(registry.owner("alice").isEmpty());
        Assertions.assertTrue(registry.deletePendingKey("alice"));

        load.set(1);
        registry.createKey("alice");

        Assertions.assertEquals(Optional.of("chat-1"), awaitOwner("alice"));
    }

    private AtomicInteger start(String serviceId, int load) {
        AtomicInteger onlineUsers = new AtomicInteger(load);
        elections.add(
                ZooKeeperKeyElection.start(
                        server.getConnectString(),
                        serviceId,
                        onlineUsers::get,
                        CAPACITY,
                        VOTE_WINDOW_MILLIS));
        return onlineUsers;
    }

    private Optional<String> awaitOwner(String key) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            Optional<String> owner = registry.owner(key);
            if (owner.isPresent()) {
                return owner;
            }
            try {
                TimeUnit.MILLISECONDS.sleep(25);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return registry.owner(key);
    }
}
