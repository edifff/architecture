package ru.archlabs.chat.coordination;

import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.KeeperException;

/**
 * Builds connected Curator clients and creates the coordination paths.
 */
final class ZooKeeperClients {
    private static final int CONNECT_TIMEOUT_SECONDS = 10;
    private static final int SESSION_TIMEOUT_MILLIS = 10_000;
    private static final int CONNECTION_TIMEOUT_MILLIS = 5_000;
    private static final int RETRY_BASE_MILLIS = 500;
    private static final int RETRY_ATTEMPTS = 3;

    private ZooKeeperClients() {
    }

    static CuratorFramework connect(String connectString) {
        CuratorFramework client =
                CuratorFrameworkFactory.builder()
                        .connectString(connectString)
                        .namespace(RegistryPaths.NAMESPACE)
                        .retryPolicy(
                                new ExponentialBackoffRetry(
                                        RETRY_BASE_MILLIS, RETRY_ATTEMPTS))
                        .sessionTimeoutMs(SESSION_TIMEOUT_MILLIS)
                        .connectionTimeoutMs(CONNECTION_TIMEOUT_MILLIS)
                        .build();
        client.start();
        try {
            if (!client.blockUntilConnected(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                client.close();
                throw new CoordinationException(
                        "Cannot connect to ZooKeeper: " + connectString);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            client.close();
            throw new CoordinationException(
                    "Interrupted while connecting to ZooKeeper", exception);
        }
        return client;
    }

    static void ensurePath(CuratorFramework client, String path) {
        try {
            if (client.checkExists().forPath(path) == null) {
                client.create().creatingParentsIfNeeded().forPath(path);
            }
        } catch (KeeperException.NodeExistsException ignored) {
            // Another client created the path first.
        } catch (Exception exception) {
            throw new CoordinationException("Cannot create ZooKeeper path: " + path, exception);
        }
    }
}
