package ru.archlabs.chat.coordination;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.nodes.PersistentNode;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;

/**
 * Publishes one chat service as an ephemeral ZooKeeper node with its live load.
 */
public final class ZooKeeperServiceLoadPublisher implements ServiceLoadPublisher {
    private static final int REGISTER_TIMEOUT_SECONDS = 10;
    private static final int PUBLISH_ATTEMPTS = 3;
    private static final long PUBLISH_RETRY_MILLIS = 50L;
    private static final String REGISTER_FAILED = "Cannot register chat service: ";
    private static final String PUBLISH_FAILED = "Cannot publish chat service load";
    private static final String CLOSE_FAILED = "Cannot close chat service node";

    private final CuratorFramework client;
    private final PersistentNode node;
    private final String host;
    private final int port;

    private ZooKeeperServiceLoadPublisher(
            CuratorFramework client, PersistentNode node, String host, int port) {
        this.client = client;
        this.node = node;
        this.host = host;
        this.port = port;
    }

    public static ZooKeeperServiceLoadPublisher register(
            String connectString, String id, String host, int port) {
        requireText(connectString, "ZooKeeper connect string");
        requireText(id, "Service id");
        requireText(host, "Service host");
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Service port is invalid");
        }
        CuratorFramework client = ZooKeeperClients.connect(connectString);
        try {
            ZooKeeperClients.ensurePath(client, RegistryPaths.SERVICES);
            PersistentNode node =
                    new PersistentNode(
                            client,
                            CreateMode.EPHEMERAL,
                            false,
                            RegistryPaths.serviceNode(id),
                            ServiceNodeCodec.encode(host, port, 0));
            node.start();
            if (!node.waitForInitialCreate(REGISTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                closeQuietly(node);
                throw new CoordinationException(REGISTER_FAILED + id);
            }
            return new ZooKeeperServiceLoadPublisher(client, node, host, port);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            client.close();
            throw new CoordinationException(
                    "Interrupted while registering chat service: " + id, exception);
        } catch (RuntimeException exception) {
            client.close();
            throw exception;
        } catch (Exception exception) {
            client.close();
            throw new CoordinationException(REGISTER_FAILED + id, exception);
        }
    }

    @Override
    public void publish(int onlineUsers) {
        if (onlineUsers < 0) {
            throw new IllegalArgumentException("Online user count must not be negative");
        }
        byte[] data = ServiceNodeCodec.encode(host, port, onlineUsers);
        for (int attempt = 0; attempt < PUBLISH_ATTEMPTS; attempt++) {
            try {
                node.setData(data);
                client.setData().forPath(node.getActualPath(), data);
                return;
            } catch (KeeperException.NoNodeException exception) {
                pauseBeforeRetry();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new CoordinationException(PUBLISH_FAILED, exception);
            } catch (Exception exception) {
                throw new CoordinationException(PUBLISH_FAILED, exception);
            }
        }
        throw new CoordinationException(PUBLISH_FAILED);
    }

    @Override
    public void close() {
        try {
            node.close();
        } catch (IOException exception) {
            throw new CoordinationException(CLOSE_FAILED, exception);
        } finally {
            client.close();
        }
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private static void pauseBeforeRetry() {
        try {
            TimeUnit.MILLISECONDS.sleep(PUBLISH_RETRY_MILLIS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new CoordinationException(PUBLISH_FAILED, exception);
        }
    }

    private static void closeQuietly(PersistentNode node) {
        try {
            node.close();
        } catch (IOException ignored) {
            // The client is closed below; the ephemeral node disappears with it.
        }
    }
}
