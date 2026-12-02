package ru.archlabs.chat.coordination;

import java.nio.charset.StandardCharsets;

/**
 * Encodes a live service node as host, port, and online users.
 */
final class ServiceNodeCodec {
    private static final String SEPARATOR = "\n";
    private static final int PART_COUNT = 3;
    private static final String MALFORMED = "Malformed service node: ";

    private ServiceNodeCodec() {
    }

    static byte[] encode(String host, int port, int onlineUsers) {
        String data = host + SEPARATOR + port + SEPARATOR + onlineUsers;
        return data.getBytes(StandardCharsets.UTF_8);
    }

    static ChatServiceNode decode(String id, byte[] data) {
        String[] parts = new String(data, StandardCharsets.UTF_8).split(SEPARATOR, -1);
        if (parts.length != PART_COUNT) {
            throw new CoordinationException(MALFORMED + id);
        }
        try {
            return new ChatServiceNode(
                    id, parts[0], Integer.parseInt(parts[1]), Integer.parseInt(parts[2]));
        } catch (NumberFormatException exception) {
            throw new CoordinationException(MALFORMED + id, exception);
        }
    }
}
