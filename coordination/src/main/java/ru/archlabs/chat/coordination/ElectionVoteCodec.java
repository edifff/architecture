package ru.archlabs.chat.coordination;

import java.nio.charset.StandardCharsets;

/**
 * Encodes a candidacy as service id and current load.
 */
final class ElectionVoteCodec {
    private static final String SEPARATOR = "\n";
    private static final int PART_COUNT = 2;
    private static final String MALFORMED = "Malformed election vote";

    private ElectionVoteCodec() {
    }

    static byte[] encode(String serviceId, int load) {
        return (serviceId + SEPARATOR + load).getBytes(StandardCharsets.UTF_8);
    }

    static ElectionVote decode(byte[] data) {
        String[] parts = new String(data, StandardCharsets.UTF_8).split(SEPARATOR, -1);
        if (parts.length != PART_COUNT) {
            throw new CoordinationException(MALFORMED);
        }
        try {
            return new ElectionVote(parts[0], Integer.parseInt(parts[1]));
        } catch (NumberFormatException exception) {
            throw new CoordinationException(MALFORMED, exception);
        }
    }
}
