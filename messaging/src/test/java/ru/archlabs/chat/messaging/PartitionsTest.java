package ru.archlabs.chat.messaging;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

final class PartitionsTest {
    @Test
    void shardOfMatchesKnownFnvValues() {
        Assertions.assertEquals(2, Partitions.shardOf("alice", 3));
        Assertions.assertEquals(0, Partitions.shardOf("bob", 3));
        Assertions.assertEquals(1, Partitions.shardOf("carol", 3));
    }

    @Test
    void shardOfNormalizesWhitespace() {
        Assertions.assertEquals(Partitions.shardOf("alice", 3), Partitions.shardOf(" alice ", 3));
    }
}
