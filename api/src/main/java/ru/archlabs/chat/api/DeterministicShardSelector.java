package ru.archlabs.chat.api;

import java.util.List;

/**
 * Stable FNV-1a routing used for the in-process and deterministic fallbacks.
 */
public final class DeterministicShardSelector implements ShardSelector {
    @Override
    public String select(String key, List<String> shardIds) {
        if (shardIds == null || shardIds.isEmpty()) {
            throw new IllegalArgumentException("At least one chat shard is required");
        }
        return shardIds.get(new ShardRouter(shardIds.size()).indexOf(key));
    }
}
