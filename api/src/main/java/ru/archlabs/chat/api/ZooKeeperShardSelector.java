package ru.archlabs.chat.api;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import ru.archlabs.chat.coordination.KeyRegistry;
import ru.archlabs.chat.domain.ChatInternalException;
import ru.archlabs.chat.domain.ChatUnavailableException;
import ru.archlabs.chat.domain.ChatValidationException;

/**
 * Proposes a new request key to ZooKeeper and waits for the processing services to elect
 * its owner.
 */
public final class ZooKeeperShardSelector implements ShardSelector {
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(5);
    private static final long POLL_MILLIS = 25L;
    private static final String BLANK_KEY = "Shard key must not be blank";
    private static final String NO_SHARDS = "At least one chat shard is required";
    private static final String NO_OWNER = "No chat service claimed key: ";
    private static final String UNKNOWN_OWNER = "Key is assigned to an unavailable shard: ";

    private final KeyRegistry registry;
    private final Duration timeout;

    public ZooKeeperShardSelector(KeyRegistry registry) {
        this(registry, DEFAULT_TIMEOUT);
    }

    public ZooKeeperShardSelector(KeyRegistry registry, Duration timeout) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
    }

    @Override
    public String select(String key, List<String> shardIds) {
        if (key == null || key.isBlank()) {
            throw new ChatValidationException(BLANK_KEY);
        }
        if (shardIds == null || shardIds.isEmpty()) {
            throw new ChatInternalException(NO_SHARDS);
        }
        String normalized = key.strip();
        Optional<String> owner = registry.owner(normalized);
        if (owner.isEmpty()) {
            registry.createKey(normalized);
            owner = awaitOwner(normalized);
        }
        if (owner.isEmpty()) {
            deletePending(normalized);
            throw new ChatUnavailableException(NO_OWNER + normalized);
        }
        return requireConfigured(owner.get(), shardIds);
    }

    @Override
    public void close() {
        registry.close();
    }

    private void deletePending(String key) {
        try {
            registry.deletePendingKey(key);
        } catch (RuntimeException ignored) {
            // The assignment failed; a leftover pending key is retried next time.
        }
    }

    private Optional<String> awaitOwner(String key) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            Optional<String> owner = registry.owner(key);
            if (owner.isPresent()) {
                return owner;
            }
            try {
                TimeUnit.MILLISECONDS.sleep(POLL_MILLIS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new ChatInternalException(
                        "Interrupted while waiting for key election", exception);
            }
        }
        return registry.owner(key);
    }

    private static String requireConfigured(String shardId, List<String> shardIds) {
        if (!shardIds.contains(shardId)) {
            throw new ChatUnavailableException(UNKNOWN_OWNER + shardId);
        }
        return shardId;
    }
}
