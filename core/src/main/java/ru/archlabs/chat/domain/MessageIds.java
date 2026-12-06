package ru.archlabs.chat.domain;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Deterministic message and notification ids for at-least-once Kafka delivery.
 */
public final class MessageIds {
    private static final int HASH_BYTES = 8;
    private static final long SIGN_MASK = 0x7fffffffffffffffL;
    private static final AtomicLong FALLBACK = new AtomicLong(System.currentTimeMillis() << 20);

    private static final ThreadLocal<String> COMMAND = new ThreadLocal<String>();

    private MessageIds() {
    }

    /**
     * Runs an action with a command id so message ids are stable across replays.
     *
     * @param requestId command request id
     * @param action action to run
     * @param <T> result type
     * @return action result
     */
    public static <T> T withCommand(String requestId, Supplier<T> action) {
        String previous = COMMAND.get();
        COMMAND.set(requestId);
        try {
            return action.get();
        } finally {
            if (previous == null) {
                COMMAND.remove();
            } else {
                COMMAND.set(previous);
            }
        }
    }

    /**
     * Returns the message id for the current command, or a fresh id outside a command.
     *
     * @return positive message id
     */
    public static long nextMessageId() {
        String requestId = COMMAND.get();
        if (requestId == null) {
            return positive(FALLBACK.incrementAndGet());
        }
        return messageId(requestId);
    }

    /**
     * Derives a stable positive message id from a request id.
     *
     * @param requestId request id
     * @return positive message id
     */
    public static long messageId(String requestId) {
        return positive(hash(requestId));
    }

    /**
     * Derives a stable positive notification id from a message and recipient.
     *
     * @param messageId message id
     * @param recipient recipient name
     * @return positive notification id
     */
    public static long notificationId(long messageId, String recipient) {
        return positive(hash(messageId + ":" + recipient));
    }

    private static long hash(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Id source must not be blank");
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            long hash = 0L;
            for (int index = 0; index < HASH_BYTES; index++) {
                hash = (hash << 8) | (bytes[index] & 0xffL);
            }
            return hash;
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    private static long positive(long value) {
        long positive = value & SIGN_MASK;
        return positive == 0L ? 1L : positive;
    }
}
