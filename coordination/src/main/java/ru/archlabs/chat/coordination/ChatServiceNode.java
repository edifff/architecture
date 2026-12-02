package ru.archlabs.chat.coordination;

/**
 * One live chat service and its current number of online sessions.
 */
public record ChatServiceNode(String id, String host, int port, int onlineUsers) {
    public ChatServiceNode {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("Service id must not be blank");
        }
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Service host must not be blank");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Service port is invalid");
        }
        if (onlineUsers < 0) {
            throw new IllegalArgumentException("Online user count must not be negative");
        }
    }
}
