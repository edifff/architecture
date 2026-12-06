package ru.archlabs.chat.messaging;

/**
 * Stable FNV-1a mapping from a user key to a Kafka partition or storage shard.
 */
public final class Partitions {
    private static final long FNV_OFFSET_BASIS = 0xcbf29ce484222325L;
    private static final long FNV_PRIME = 0x100000001b3L;

    private Partitions() {
    }

    /**
     * Returns the partition index for a user key.
     *
     * @param user non-blank user key
     * @param shardCount positive number of partitions
     * @return zero-based partition index
     */
    public static int shardOf(String user, int shardCount) {
        if (user == null || user.isBlank()) {
            throw new IllegalArgumentException("Partition key must not be blank");
        }
        if (shardCount < 1) {
            throw new IllegalArgumentException("Partition count must be positive");
        }
        long hash = FNV_OFFSET_BASIS;
        String key = user.strip();
        for (int index = 0; index < key.length(); index++) {
            hash ^= key.charAt(index);
            hash *= FNV_PRIME;
        }
        return (int) Long.remainderUnsigned(hash, shardCount);
    }
}
