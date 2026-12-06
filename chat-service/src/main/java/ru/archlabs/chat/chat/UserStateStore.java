package ru.archlabs.chat.chat;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import ru.archlabs.proto.messaging.UserStateEvent;

/**
 * In-memory projection of the compacted {@code chat.users} topic.
 */
public final class UserStateStore {
    private final ConcurrentHashMap<String, LocalUser> users =
            new ConcurrentHashMap<String, LocalUser>();

    /**
     * Finds a user in the local projection.
     *
     * @param name user name
     * @return present user
     */
    public Optional<LocalUser> find(String name) {
        return Optional.ofNullable(users.get(name));
    }

    /**
     * Puts a user into the local projection.
     *
     * @param user user state
     */
    public void put(LocalUser user) {
        users.put(user.name(), user);
    }

    /**
     * Returns every known user.
     *
     * @return snapshot of users
     */
    public List<LocalUser> all() {
        return List.copyOf(users.values());
    }

    /**
     * Applies a compacted user-state event.
     *
     * @param event user event
     */
    public void onEvent(UserStateEvent event) {
        put(
                new LocalUser(
                        event.getUser(),
                        event.getOnline(),
                        event.getNotificationsEnabled(),
                        Instant.ofEpochMilli(event.getLastSeenEpochMillis())));
    }
}
