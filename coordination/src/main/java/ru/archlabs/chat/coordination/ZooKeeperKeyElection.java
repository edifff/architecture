package ru.archlabs.chat.coordination;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;

/**
 * Votes for new request keys when the service still has capacity.
 */
public final class ZooKeeperKeyElection implements AutoCloseable {
    public static final long DEFAULT_VOTE_WINDOW_MILLIS = 200L;
    private static final int READY_TIMEOUT_SECONDS = 10;

    private static final String START_FAILED = "Cannot start key election: ";
    private static final String VOTE_FAILED = "Cannot vote for key: ";
    private static final String READ_FAILED = "Cannot read election: ";
    private static final String CLAIM_FAILED = "Cannot claim key: ";
    private static final String PATH_SEPARATOR = "/";
    private static final String ELECTION_PREFIX = "election: ";

    private final CuratorFramework client;
    private final String serviceId;
    private final IntSupplier onlineUsers;
    private final int capacity;
    private final long voteWindowMillis;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<String> voted = ConcurrentHashMap.newKeySet();
    private CuratorCache keys;

    private ZooKeeperKeyElection(
            CuratorFramework client,
            String serviceId,
            IntSupplier onlineUsers,
            int capacity,
            long voteWindowMillis) {
        this.client = client;
        this.serviceId = serviceId;
        this.onlineUsers = onlineUsers;
        this.capacity = capacity;
        this.voteWindowMillis = voteWindowMillis;
    }

    public static ZooKeeperKeyElection start(
            String connectString, String serviceId, IntSupplier onlineUsers, int capacity) {
        return start(
                connectString,
                serviceId,
                onlineUsers,
                capacity,
                DEFAULT_VOTE_WINDOW_MILLIS);
    }

    public static ZooKeeperKeyElection start(
            String connectString,
            String serviceId,
            IntSupplier onlineUsers,
            int capacity,
            long voteWindowMillis) {
        if (connectString == null || connectString.isBlank()) {
            throw new IllegalArgumentException("ZooKeeper connect string must not be blank");
        }
        if (serviceId == null || serviceId.isBlank()) {
            throw new IllegalArgumentException("Service id must not be blank");
        }
        Objects.requireNonNull(onlineUsers, "onlineUsers");
        if (capacity < 0) {
            throw new IllegalArgumentException("Capacity must not be negative");
        }
        if (voteWindowMillis < 0) {
            throw new IllegalArgumentException("Vote window must not be negative");
        }
        CuratorFramework client = ZooKeeperClients.connect(connectString);
        try {
            ZooKeeperClients.ensurePath(client, RegistryPaths.KEYS);
            ZooKeeperClients.ensurePath(client, RegistryPaths.ELECTIONS);
            ZooKeeperKeyElection election =
                    new ZooKeeperKeyElection(
                            client, serviceId, onlineUsers, capacity, voteWindowMillis);
            election.watch();
            return election;
        } catch (RuntimeException exception) {
            client.close();
            throw exception;
        } catch (Exception exception) {
            client.close();
            throw new CoordinationException(START_FAILED + serviceId, exception);
        }
    }

    @Override
    public void close() {
        try {
            if (keys != null) {
                keys.close();
            }
        } finally {
            workers.shutdownNow();
            client.close();
        }
    }

    private void watch() {
        keys = CuratorCache.build(client, RegistryPaths.KEYS);
        CountDownLatch ready = new CountDownLatch(1);
        CuratorCacheListener listener =
                CuratorCacheListener.builder()
                        .forCreates(this::onCreated)
                        .forDeletes(this::onDeleted)
                        .forInitialized(
                                () -> {
                                    replay();
                                    ready.countDown();
                                })
                        .build();
        keys.listenable().addListener(listener);
        keys.start();
        try {
            if (!ready.await(READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new CoordinationException(START_FAILED + serviceId);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new CoordinationException(START_FAILED + serviceId, exception);
        }
    }

    private void replay() {
        keys.stream().forEach(this::onCreated);
    }

    private void onCreated(ChildData data) {
        if (!isKey(data.getPath()) || !voted.add(data.getPath())) {
            return;
        }
        try {
            workers.submit(() -> vote(data.getPath(), data.getData()));
        } catch (RejectedExecutionException ignored) {
            // The election is closing.
        }
    }

    private void onDeleted(ChildData data) {
        if (isKey(data.getPath())) {
            voted.remove(data.getPath());
        }
    }

    private static boolean isKey(String path) {
        return path.startsWith(RegistryPaths.KEYS + PATH_SEPARATOR)
                && path.indexOf('/', RegistryPaths.KEYS.length() + 1) < 0;
    }

    private void vote(String keyPath, byte[] assignment) {
        if (assignment != null && assignment.length > 0) {
            return;
        }
        try {
            if (isAssigned(keyPath)) {
                return;
            }
        } catch (KeeperException.NoNodeException exception) {
            return;
        } catch (Exception exception) {
            throw new CoordinationException(READ_FAILED + keyPath, exception);
        }
        int load = onlineUsers.getAsInt();
        if (load >= capacity) {
            System.out.println(
                    ELECTION_PREFIX
                            + serviceId
                            + " abstains for "
                            + keyPath
                            + " ("
                            + load
                            + PATH_SEPARATOR
                            + capacity
                            + ")");
            return;
        }
        String electionPath = RegistryPaths.electionNode(keyPath);
        try {
            client.create()
                    .creatingParentsIfNeeded()
                    .withMode(CreateMode.EPHEMERAL_SEQUENTIAL)
                    .forPath(
                            electionPath + RegistryPaths.VOTE_PREFIX,
                            ElectionVoteCodec.encode(serviceId, load));
        } catch (Exception exception) {
            throw new CoordinationException(VOTE_FAILED + keyPath, exception);
        }
        pause(voteWindowMillis);
        ElectionVote winner = winner(electionPath);
        if (winner == null || !winner.serviceId().equals(serviceId)) {
            return;
        }
        claim(keyPath, electionPath);
    }

    private boolean isAssigned(String keyPath) throws Exception {
        byte[] data = client.getData().forPath(keyPath);
        return data != null && data.length > 0;
    }

    private ElectionVote winner(String electionPath) {
        try {
            List<String> votes = client.getChildren().forPath(electionPath);
            ElectionVote best = null;
            for (String vote : votes) {
                byte[] data;
                try {
                    data =
                            client.getData()
                                    .forPath(electionPath + PATH_SEPARATOR + vote);
                } catch (KeeperException.NoNodeException ignored) {
                    continue;
                }
                ElectionVote candidate = ElectionVoteCodec.decode(data);
                if (best == null || compare(candidate, best) < 0) {
                    best = candidate;
                }
            }
            return best;
        } catch (KeeperException.NoNodeException exception) {
            return null;
        } catch (Exception exception) {
            throw new CoordinationException(READ_FAILED + electionPath, exception);
        }
    }

    private void claim(String keyPath, String electionPath) {
        try {
            client.setData()
                    .withVersion(0)
                    .forPath(keyPath, serviceId.getBytes(StandardCharsets.UTF_8));
            System.out.println(ELECTION_PREFIX + keyPath + " -> " + serviceId);
            cleanup(electionPath);
        } catch (KeeperException.BadVersionException exception) {
            // Another service claimed the key first.
        } catch (KeeperException.NoNodeException exception) {
            // The key was removed before the claim.
        } catch (Exception exception) {
            throw new CoordinationException(CLAIM_FAILED + keyPath, exception);
        }
    }

    private void cleanup(String electionPath) {
        try {
            client.delete().deletingChildrenIfNeeded().forPath(electionPath);
        } catch (KeeperException.NoNodeException ignored) {
            // The winner already removed it.
        } catch (Exception exception) {
            System.err.println("election cleanup failed: " + exception.getMessage());
        }
    }

    private static int compare(ElectionVote left, ElectionVote right) {
        int byLoad = Integer.compare(left.load(), right.load());
        if (byLoad != 0) {
            return byLoad;
        }
        return left.serviceId().compareTo(right.serviceId());
    }

    private static void pause(long millis) {
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new CoordinationException("Interrupted during key election", exception);
        }
    }
}
