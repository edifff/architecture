package ru.archlabs.chat.chat;

import java.time.Instant;
import java.util.Objects;

/**
 * Local view of a user's presence and notification preference.
 */
public record LocalUser(
        String name, boolean online, boolean notificationsEnabled, Instant lastSeen) {
    public LocalUser {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(lastSeen, "lastSeen");
    }
}
