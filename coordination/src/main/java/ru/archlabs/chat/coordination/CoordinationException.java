package ru.archlabs.chat.coordination;

/**
 * Failure while talking to the coordination service.
 */
public final class CoordinationException extends RuntimeException {
    public CoordinationException(String message) {
        super(message);
    }

    public CoordinationException(String message, Throwable cause) {
        super(message, cause);
    }
}
