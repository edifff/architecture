package ru.archlabs.chat.coordination;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Durable request-key assignments and the live chat service directory.
 */
public interface KeyRegistry extends AutoCloseable {
    Optional<String> owner(String key);

    boolean createKey(String key);

    boolean deletePendingKey(String key);

    List<ChatServiceNode> services(Collection<String> serviceIds);

    @Override
    void close();
}
