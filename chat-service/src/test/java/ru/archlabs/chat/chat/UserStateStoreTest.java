package ru.archlabs.chat.chat;

import java.time.Instant;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.proto.messaging.UserStateEvent;

final class UserStateStoreTest {
    @Test
    void appliesCompactedUserEvents() {
        UserStateStore store = new UserStateStore();

        store.onEvent(UserStateEvent.newBuilder()
                .setUser("alice")
                .setOnline(true)
                .setNotificationsEnabled(true)
                .setLastSeenEpochMillis(1000)
                .build());

        LocalUser user = store.find("alice").orElseThrow();
        Assertions.assertTrue(user.online());
        Assertions.assertEquals(Instant.ofEpochMilli(1000), user.lastSeen());
        Assertions.assertEquals(1, store.all().size());
    }

    @Test
    void laterEventReplacesEarlierState() {
        UserStateStore store = new UserStateStore();
        store.put(new LocalUser("alice", true, true, Instant.ofEpochMilli(1000)));

        store.onEvent(UserStateEvent.newBuilder()
                .setUser("alice")
                .setOnline(false)
                .setNotificationsEnabled(false)
                .setLastSeenEpochMillis(2000)
                .build());

        LocalUser user = store.find("alice").orElseThrow();
        Assertions.assertFalse(user.online());
        Assertions.assertFalse(user.notificationsEnabled());
    }
}
