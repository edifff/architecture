package ru.archlabs.chat.api;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.domain.ChatInternalException;
import ru.archlabs.chat.domain.ChatUnavailableException;
import ru.archlabs.chat.domain.ChatValidationException;

final class ZooKeeperShardSelectorTest {
    private static final List<String> SHARDS = List.of("chat-1", "chat-2", "chat-3");

    private final FakeKeyRegistry registry = new FakeKeyRegistry();
    private final ShardSelector selector =
            new ZooKeeperShardSelector(registry, Duration.ofMillis(80));

    @Test
    void reusesRegisteredAssignment() {
        registry.owners().put("alice", "chat-2");

        Assertions.assertEquals("chat-2", selector.select("alice", SHARDS));
        Assertions.assertTrue(registry.created().isEmpty());
    }

    @Test
    void createsKeyAndWaitsForTheVote() {
        registry.eventualOwner("chat-2");
        registry.pollsBeforeOwner(2);

        Assertions.assertEquals("chat-2", selector.select("alice", SHARDS));
        Assertions.assertEquals(List.of("alice"), registry.created());
    }

    @Test
    void timesOutWhenNoServiceVotes() {
        Assertions.assertThrows(
                ChatUnavailableException.class, () -> selector.select("alice", SHARDS));
        Assertions.assertEquals(List.of("alice"), registry.created());
        Assertions.assertEquals(List.of("alice"), registry.deleted());
    }

    @Test
    void rejectsKeyAssignedToRemovedService() {
        registry.owners().put("alice", "chat-9");

        Assertions.assertThrows(
                ChatUnavailableException.class, () -> selector.select("alice", SHARDS));
    }

    @Test
    void rejectsBlankKey() {
        Assertions.assertThrows(
                ChatValidationException.class, () -> selector.select("   ", SHARDS));
    }

    @Test
    void rejectsEmptyShardList() {
        Assertions.assertThrows(
                ChatInternalException.class, () -> selector.select("alice", List.of()));
    }
}
