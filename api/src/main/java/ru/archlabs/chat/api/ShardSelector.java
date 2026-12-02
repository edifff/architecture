package ru.archlabs.chat.api;

import java.util.List;

/**
 * Chooses the chat service that owns one request key.
 */
public interface ShardSelector extends AutoCloseable {
    String select(String key, List<String> shardIds);

    @Override
    default void close() {
    }
}
