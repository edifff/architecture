package ru.archlabs.chat.coordination;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;

/**
 * ZooKeeper-backed key assignments and live service discovery.
 */
public final class ZooKeeperKeyRegistry implements KeyRegistry {
    private static final String BLANK_KEY = "Key must not be blank";
    private static final String BLANK_CONNECT = "ZooKeeper connect string must not be blank";

    private final CuratorFramework client;

    private ZooKeeperKeyRegistry(CuratorFramework client) {
        this.client = client;
        ZooKeeperClients.ensurePath(client, RegistryPaths.KEYS);
        ZooKeeperClients.ensurePath(client, RegistryPaths.SERVICES);
        ZooKeeperClients.ensurePath(client, RegistryPaths.ELECTIONS);
    }

    public static ZooKeeperKeyRegistry connect(String connectString) {
        if (connectString == null || connectString.isBlank()) {
            throw new IllegalArgumentException(BLANK_CONNECT);
        }
        return new ZooKeeperKeyRegistry(ZooKeeperClients.connect(connectString));
    }

    @Override
    public Optional<String> owner(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException(BLANK_KEY);
        }
        try {
            byte[] data = client.getData().forPath(RegistryPaths.keyNode(key));
            if (data == null || data.length == 0) {
                return Optional.empty();
            }
            return Optional.of(new String(data, StandardCharsets.UTF_8));
        } catch (KeeperException.NoNodeException exception) {
            return Optional.empty();
        } catch (Exception exception) {
            throw new CoordinationException("Cannot read assignment for key: " + key, exception);
        }
    }

    @Override
    public boolean createKey(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException(BLANK_KEY);
        }
        try {
            client.create()
                    .creatingParentsIfNeeded()
                    .withMode(CreateMode.PERSISTENT)
                    .forPath(RegistryPaths.keyNode(key), new byte[0]);
            return true;
        } catch (KeeperException.NodeExistsException exception) {
            return false;
        } catch (Exception exception) {
            throw new CoordinationException("Cannot create key: " + key, exception);
        }
    }

    @Override
    public boolean deletePendingKey(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException(BLANK_KEY);
        }
        String path = RegistryPaths.keyNode(key);
        try {
            Stat stat = new Stat();
            byte[] data = client.getData().storingStatIn(stat).forPath(path);
            if (data != null && data.length > 0) {
                return false;
            }
            client.delete().withVersion(stat.getVersion()).forPath(path);
            return true;
        } catch (KeeperException.NoNodeException exception) {
            return false;
        } catch (KeeperException.BadVersionException exception) {
            return false;
        } catch (Exception exception) {
            throw new CoordinationException("Cannot delete pending key: " + key, exception);
        }
    }

    @Override
    public List<ChatServiceNode> services(Collection<String> serviceIds) {
        if (serviceIds == null) {
            throw new IllegalArgumentException("Service ids must not be null");
        }
        ArrayList<ChatServiceNode> nodes = new ArrayList<ChatServiceNode>();
        for (String serviceId : serviceIds) {
            if (serviceId == null || serviceId.isBlank()) {
                continue;
            }
            try {
                byte[] data = client.getData().forPath(RegistryPaths.serviceNode(serviceId));
                nodes.add(ServiceNodeCodec.decode(serviceId, data));
            } catch (KeeperException.NoNodeException exception) {
                // The service is not live.
            } catch (Exception exception) {
                throw new CoordinationException(
                        "Cannot read service node: " + serviceId, exception);
            }
        }
        return List.copyOf(nodes);
    }

    @Override
    public void close() {
        client.close();
    }
}
